"""Balanced fixed-size experiment and a reusable monotonic-clock send scheduler."""
import argparse
import asyncio
import csv
import json
import random
import time
from collections import Counter, defaultdict
from pathlib import Path

METHODS = [
    'eventhubs-amqp', 'eventhubs-wss', 'eventhubs-https', 'beam-http',
    'funnel-http', 'mqtt-tls', 'mqtt-wss', 'webpubsub', 'beam-mqtt',
    'beam-websocket', 'container-https', 'container-wss', 'vm-https', 'vm-wss',
]
RESUME_METHODS = {'mqtt-tls', 'mqtt-wss', 'beam-mqtt', 'funnel-http', 'vm-wss'}
SIZES = (15000, 20000)
INTERVAL_NS = 100_000_000
WARMUP_COUNT = 100
MEASURED_COUNT = 75
ROUNDS = 4
IDLE_NS = 5_000_000_000
MAX_LATENESS_NS = 50_000_000
MAX_CLOCK_HALFWIDTH_MS = 25


def build_cases(include_resume=False):
    cases = []
    for rnd in range(ROUNDS):
        routes = METHODS.copy()
        random.Random(20261130 + rnd // 2).shuffle(routes)
        if rnd % 2:
            routes.reverse()
        sizes = SIZES if rnd in (0, 3) else SIZES[::-1]
        for position, method in enumerate(routes):
            profiles = ['steady']
            if include_resume and method in RESUME_METHODS:
                profiles = ['steady', 'resume'] if rnd in (0, 3) else ['resume', 'steady']
            for profile in profiles:
                for size in sizes:
                    cases.append({
                        'case_id': f'{profile}-r{rnd + 1:02d}-{method}-{size}',
                        'method': method, 'round': rnd, 'route_position': position,
                        'profile': profile, 'payload_bytes': size,
                        'size_position': sizes.index(size),
                        'warmup_count': WARMUP_COUNT, 'measured_count': MEASURED_COUNT,
                        'interval_ns': INTERVAL_NS,
                        'gap_before_main_ns': INTERVAL_NS if profile == 'steady' else IDLE_NS,
                    })
    return cases


def events(case):
    """Offsets are relative to first warmup; no clock/API work occurs in this span."""
    interval = case['interval_ns']
    for i in range(case['warmup_count']):
        yield {'phase': 'warmup', 'seq': -i - 1, 'offset_ns': i * interval,
               'size': case['payload_bytes']}
    first = (case['warmup_count'] - 1) * interval + case['gap_before_main_ns']
    for i in range(case['measured_count']):
        yield {'phase': 'measured', 'seq': i, 'offset_ns': first + i * interval,
               'size': case['payload_bytes']}


async def emit_schedule(case, submit, *, now_ns=time.perf_counter_ns,
                        sleep=asyncio.sleep, start_ns=None, spin_ns=0):
    """The same function drives real sends and a virtual-clock verification."""
    start = now_ns() + 50_000_000 if start_ns is None else start_ns
    for event in events(case):
        target = start + event['offset_ns']
        await sleep(max(0, target - now_ns() - spin_ns) / 1e9)
        while spin_ns and now_ns() < target:
            pass
        lateness = now_ns() - target
        if lateness > MAX_LATENESS_NS:
            failure = RuntimeError('source_schedule_late')
            failure.lateness_ns, failure.seq = lateness, event['seq']
            raise failure
        # submit schedules adapter work without waiting for network ACK/receipt.
        await submit(event, target)


def validate_plan(cases):
    assert len({c['case_id'] for c in cases}) == len(cases)
    grouped = defaultdict(list)
    for case in cases:
        grouped[case['method'], case['profile']].append(case)
        planned = list(events(case))
        assert len(planned) == WARMUP_COUNT + MEASURED_COUNT
        assert {e['size'] for e in planned} == {case['payload_bytes']}
        assert len({e['seq'] for e in planned}) == len(planned)
        gaps = [b['offset_ns'] - a['offset_ns'] for a, b in zip(planned, planned[1:])]
        assert gaps[WARMUP_COUNT - 1] == case['gap_before_main_ns']
        assert all(g == INTERVAL_NS for i, g in enumerate(gaps) if i != WARMUP_COUNT - 1)
    for group in grouped.values():
        assert len(group) == ROUNDS * 2
        for size in SIZES:
            chosen = [c for c in group if c['payload_bytes'] == size]
            assert sum(c['measured_count'] for c in chosen) == 300
            assert Counter(c['size_position'] for c in chosen) == {0: 2, 1: 2}
        for rnd in range(ROUNDS):
            assert {c['payload_bytes'] for c in group if c['round'] == rnd} == set(SIZES)
    for rnd in (0, 2):
        routes = lambda r: [c['method'] for c in cases
                            if c['round'] == r and c['profile'] == 'steady'
                            and c['size_position'] == 0]
        assert routes(rnd) == routes(rnd + 1)[::-1]
    return {'cases': len(cases), 'steady_cases': sum(c['profile'] == 'steady' for c in cases),
            'steady_measured_records': sum(c['measured_count'] for c in cases if c['profile'] == 'steady'),
            'resume_measured_records': sum(c['measured_count'] for c in cases if c['profile'] == 'resume'),
            'warmup_records': sum(c['warmup_count'] for c in cases),
            'nominal_payload_schedule_seconds': sum(
                (list(events(c))[-1]['offset_ns'] + INTERVAL_NS) / 1e9 for c in cases),
            'clock_and_connection_setup_time_included_in_duration': False}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--include-resume', action='store_true')
    parser.add_argument('--output-dir', type=Path)
    args = parser.parse_args()
    cases = build_cases(args.include_resume)
    summary = validate_plan(cases)
    if args.output_dir:
        args.output_dir.mkdir(parents=True, exist_ok=True)
        (args.output_dir / 'cases.json').write_text(json.dumps(
            {'schema_version': 2, 'status': 'planned_not_measured', 'summary': summary, 'cases': cases}, indent=2))
        with (args.output_dir / 'send-schedule.csv').open('w', newline='') as file:
            writer = csv.DictWriter(file, fieldnames=['case_id', 'method', 'round', 'profile', 'phase', 'seq', 'size', 'offset_ns'])
            writer.writeheader()
            for case in cases:
                for event in events(case):
                    writer.writerow({**{k: case[k] for k in ['case_id', 'method', 'round', 'profile']}, **event})
    print(json.dumps({'dry_run': True, 'cloud_access': False, **summary}))


if __name__ == '__main__':
    main()
