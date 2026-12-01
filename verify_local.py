"""Check the actual scheduler and sender offline; synthetic results stay in temp dirs."""
import ast
import asyncio
import datetime as dt
import json
import sys
import tempfile
import types
from pathlib import Path
from unittest.mock import patch

import common
import measurement_plan as plan
import sender


class VirtualClock:
    def __init__(self):
        self.value = 1_000_000_000

    def now(self):
        return self.value

    async def sleep(self, seconds):
        await asyncio.sleep(0)
        self.value += round(seconds * 1e9)
        await asyncio.sleep(0)


async def check_timetables():
    count = 0
    for case in plan.build_cases(include_resume=True):
        clock = VirtualClock()
        calls = []

        async def submit(event, target):
            calls.append((event['seq'], event['phase'], event['size'], clock.now(), target))
            clock.value += 200_000  # payload preparation costs 0.2ms in this check

        await plan.emit_schedule(case, submit, now_ns=clock.now, sleep=clock.sleep)
        assert len(calls) == 175
        main = next(i for i, row in enumerate(calls) if row[1] == 'measured')
        assert calls[main][3] - calls[main - 1][3] == case['gap_before_main_ns']
        assert all(row[3] == row[4] for row in calls)
        count += 1
    clock = VirtualClock()

    async def oversleep(seconds):
        clock.value += round(seconds * 1e9) + plan.MAX_LATENESS_NS + 1

    async def should_not_send(event, target):
        raise AssertionError('a late scheduler must stop before sending')

    try:
        await plan.emit_schedule(plan.build_cases()[0], should_not_send,
                                 now_ns=clock.now, sleep=oversleep)
    except RuntimeError as exc:
        assert str(exc) == 'source_schedule_late'
    else:
        raise AssertionError('late scheduler was not rejected')
    # Exercise the production sleep/spin branch with a ticking virtual clock.
    for profile in ('steady', 'resume'):
        case = next(c for c in plan.build_cases(True) if c['profile'] == profile)
        spinning = VirtualClock()
        calls = []

        def ticking_now():
            spinning.value += 100_000
            return spinning.value

        async def submit_spin(event, target):
            calls.append((event['phase'], spinning.value, target))

        await plan.emit_schedule(case, submit_spin, now_ns=ticking_now,
                                 sleep=spinning.sleep, spin_ns=10_000_000)
        assert len(calls) == 175 and all(0 <= now - target <= 300_000 for _, now, target in calls)
        assert abs(calls[100][1] - calls[99][1] - case['gap_before_main_ns']) <= 300_000
    return count


class Response:
    def __init__(self, value):
        self.status, self.value = 200, value

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def json(self):
        return self.value


async def check_sender(case, fail_on_close=False):
    clock = VirtualClock()
    state = {'receipts': [], 'ledger': None, 'clock_calls_at_submission_count': [],
             'http_calls_at_submission_count': [], 'closed': False}
    boot = 'synthetic-local-verification'
    baseline = types.ModuleType('transport_baseline')
    baseline.CFG = {'experiment': 'offline-only'}
    baseline.VM, baseline.HEAD, baseline.CTX = 'https://offline.invalid', {}, None
    baseline.NOTICES = {}
    baseline.digest = common.digest
    # Reuse the actual byte-counted baseline payload builder without importing
    # its private runtime configuration or any network library.
    tree = ast.parse((Path(__file__).parent / 'transport_baseline.py').read_text())
    node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'payload')
    namespace = {'dt': dt, 'encode': common.encode}
    exec(compile(ast.Module(body=[node], type_ignores=[]), '<baseline-payload>', 'exec'), namespace)
    baseline.payload = namespace['payload']

    class Session:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        def get(self, url):
            size = len(state['ledger'] or {})
            state['http_calls_at_submission_count'].append(size)
            if url.endswith('/health'):
                return Response({'boot': boot, 'ready': {'eventhubs': True, 'mqtt': True}, 'errors': []})
            return Response({'boot': boot, 'rows': state['receipts'], 'errors': []})

        def post(self, url, json):
            assert not state['ledger']
            state['http_calls_at_submission_count'].append(0)
            return Response({'boot': boot})

        def ws_connect(self, *args, **kwargs):
            return Response({})

    class Adapter:
        def __init__(self, method, run, session, ledger):
            self.errors, self.run = [], run
            state['ledger'] = ledger

        async def open(self):
            pass

        async def send(self, raw, seq):
            obj = json.loads(raw)
            source = state['ledger'][seq]
            assert len(raw) == case['payload_bytes']
            source['ack_ns'] = source['source_start_ns'] + 80_000_000
            row = {'run': self.run, 'seq': seq,
                   'vm_receive_ns': source['source_start_ns'] + 100_000_000,
                   'sha256': common.digest(obj), 'payload_bytes': len(raw)}
            state['receipts'].append(row)
            baseline.NOTICES[self.run, seq] = source['source_start_ns'] + 120_000_000

        async def drain(self):
            assert len(state['ledger']) == 175
            clock.value += 150_000_000

        async def close(self):
            state['closed'] = True
            if fail_on_close:
                self.errors.append('synthetic_close_error')

    async def calibrate(session):
        state['clock_calls_at_submission_count'].append(len(state['ledger'] or {}))
        clock.value += 2_000_000
        return {'offset_ns': 0, 'low_ns': -1_000_000, 'high_ns': 1_000_000,
                'halfwidth_ms': 1, 'at_source_ns': clock.now(), 'samples': [{'boot': boot}]}

    async def notice_loop(websocket):
        await asyncio.Future()

    async def emit(case, submit, *, spin_ns):
        assert spin_ns == 10_000_000
        await plan.emit_schedule(case, submit, now_ns=clock.now, sleep=clock.sleep)

    baseline.Adapter, baseline.clock, baseline.notice_loop = Adapter, calibrate, notice_loop
    baseline.aiohttp = types.SimpleNamespace(ClientSession=Session, TCPConnector=lambda **kw: None,
                                            ClientTimeout=lambda **kw: None)
    with tempfile.TemporaryDirectory() as folder:
        args = types.SimpleNamespace(expected_experiment='offline-only', output_dir=Path(folder))
        with patch.dict(sys.modules, {'transport_baseline': baseline}), \
             patch.object(sender.time, 'perf_counter_ns', clock.now), \
             patch.object(sender, 'emit_schedule', emit):
            assert await sender.execute(case, args) == (not fail_on_close)
        result = json.loads(next(Path(folder).glob('*.json')).read_text())
        if fail_on_close:
            assert result['status'] == 'invalid'
            assert result['adapter_errors'] == ['synthetic_close_error']
            return
        assert len(result['rows']) == 75 and len(result['warmup_rows']) == 100
        assert result['estimated_ms']['p95'] == 100
        assert result['source_gap_before_main_ms'] == case['gap_before_main_ns'] / 1e6
        assert all(r['hash_match'] and r['payload_bytes'] == case['payload_bytes'] for r in result['rows'])
        assert state['clock_calls_at_submission_count'] == [0, 175]
        assert all(n in (0, 175) for n in state['http_calls_at_submission_count'])
        assert state['closed']


async def main():
    normal = plan.validate_plan(plan.build_cases())
    extended = plan.validate_plan(plan.build_cases(include_resume=True))
    timetable_count = await check_timetables()
    for profile in ('steady', 'resume'):
        for size in plan.SIZES:
            case = next(c for c in plan.build_cases(True)
                        if c['profile'] == profile and c['payload_bytes'] == size)
            await check_sender(case)
    await check_sender(plan.build_cases()[0], fail_on_close=True)
    result = {'validation_scope': 'offline_virtual_clock_and_in_memory_receiver',
              'cloud_measurement_performed': False, 'timetables_checked': timetable_count,
              'real_sender_control_flow_checks': 4, 'late_send_guard_verified': True,
              'close_failure_is_recorded_as_invalid': True,
              'production_10ms_spin_branch_verified': True,
              'calibration_only_before_warmup_and_after_measurement': True,
              'steady_gap_ms': 100, 'resume_gap_ms': 5000,
              'primary_plan': normal, 'extended_plan': extended}
    (Path(__file__).parent / 'local-verification.json').write_text(json.dumps(result, indent=2))
    print(json.dumps(result))


if __name__ == '__main__':
    asyncio.run(main())
