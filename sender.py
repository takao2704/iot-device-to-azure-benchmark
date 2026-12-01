"""Fixed-size continuous sender; defaults to an offline plan, never a cloud run."""
import argparse
import asyncio
import json
import time
import uuid
from pathlib import Path

from common import offset_at, distribution
from measurement_plan import (
    MAX_CLOCK_HALFWIDTH_MS, MAX_LATENESS_NS, build_cases, emit_schedule, validate_plan,
)


def save_attempt(folder, case, run, result):
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{case['case_id']}-{run.rsplit('-', 1)[-1]}.json"
    with path.open('x') as file:
        json.dump(result, file, indent=2)
    return path


async def execute(case, args):
    # This byte-identical baseline supplies protocols/SDK settings, not scheduling.
    import transport_baseline as base
    if base.CFG['experiment'] != args.expected_experiment:
        raise RuntimeError('runtime_experiment_mismatch')
    run = 'controlled-' + base.CFG['experiment'] + '-' + uuid.uuid4().hex[:12]
    ledger = {}
    jobs = set()
    all_jobs = []
    adapter = None
    pre = post = None
    result = {'schema_version': 2, 'run': run, 'case': case, 'status': 'invalid',
              'source_wait_strategy': 'sleep_then_spin_last_10ms',
              'source_deadline_lateness_limit_ms': MAX_LATENESS_NS / 1e6}
    output = args.output_dir
    connector = base.aiohttp.TCPConnector(limit=128, limit_per_host=64, ssl=base.CTX, keepalive_timeout=120)
    async with base.aiohttp.ClientSession(connector=connector, headers=base.HEAD,
                                         timeout=base.aiohttp.ClientTimeout(total=30)) as session:
        async with session.get(base.VM + '/health') as response:
            health_start = await response.json()
        if not all(health_start['ready'].values()) or health_start['errors']:
            raise RuntimeError('collector_not_ready')
        async with session.ws_connect(base.VM.replace('https:', 'wss:') + '/notify',
                                      compress=0, heartbeat=20) as websocket:
            notices = asyncio.create_task(base.notice_loop(websocket))
            try:
                async with session.post(base.VM + '/case', json={'run': run, 'method': case['method']}) as response:
                    if response.status != 200:
                        raise RuntimeError('case_start_failed')
                    boot = (await response.json())['boot']
                adapter = base.Adapter(case['method'], run, session, ledger)
                await adapter.open()
                # All calibration HTTP traffic precedes warmup; it cannot insert
                # a pause between the last warmup and first measured submission.
                pre = await base.clock(session)
                if pre['halfwidth_ms'] > MAX_CLOCK_HALFWIDTH_MS:
                    raise RuntimeError('clock_bound_too_wide')

                async def handoff(raw, seq):
                    ledger[seq]['adapter_enter_ns'] = time.perf_counter_ns()
                    await adapter.send(raw, seq)
                    ledger[seq]['adapter_return_ns'] = time.perf_counter_ns()

                async def submit(event, target):
                    obj, raw = base.payload(run, event['seq'], event['size'])
                    now = time.perf_counter_ns()
                    if now - target > MAX_LATENESS_NS:
                        failure = RuntimeError('source_schedule_late')
                        failure.lateness_ns, failure.seq = now - target, event['seq']
                        raise failure
                    ledger[event['seq']] = {
                        'seq': event['seq'], 'size': event['size'], 'phase': event['phase'],
                        'sha256': base.digest(obj), 'source_start_ns': now,
                        'target_source_ns': target, 'schedule_lateness_ns': now - target,
                    }
                    task = asyncio.create_task(handoff(raw, event['seq']))
                    all_jobs.append(task)
                    jobs.add(task)
                    task.add_done_callback(jobs.discard)
                    if len(jobs) > 256:
                        raise RuntimeError('bounded_pending_limit_exceeded')

                # Keep the same absolute deadlines while reducing VM wake jitter.
                await emit_schedule(case, submit, spin_ns=10_000_000)
                # Awaiting ACKs, receipts and flush is permitted only after the
                # complete warmup+measurement source schedule has finished.
                if all_jobs:
                    await asyncio.wait_for(asyncio.gather(*all_jobs), 30)
                await adapter.drain()
                until = asyncio.get_running_loop().time() + 30
                while asyncio.get_running_loop().time() < until:
                    if all((run, seq) in base.NOTICES for seq in ledger):
                        break
                    await asyncio.sleep(.05)
                post = await base.clock(session)
                async with session.get(base.VM + '/case/' + run) as response:
                    received = await response.json()
                async with session.get(base.VM + '/health') as response:
                    health_end = await response.json()
                if any(sample['boot'] != boot for cal in (pre, post) for sample in cal['samples']):
                    raise RuntimeError('collector_restarted')
                if received['boot'] != boot or health_start['boot'] != boot or health_end['boot'] != boot:
                    raise RuntimeError('collector_restarted')
                if post['halfwidth_ms'] > MAX_CLOCK_HALFWIDTH_MS:
                    raise RuntimeError('clock_bound_too_wide')
                byseq = {}
                duplicates = 0
                for row in received['rows']:
                    if row['seq'] in byseq:
                        duplicates += 1
                    else:
                        byseq[row['seq']] = row
                observed = []
                for seq, source in ledger.items():
                    row = dict(source)
                    receiver = byseq.get(seq)
                    if receiver:
                        correction = offset_at(pre, post, source['source_start_ns'])
                        delta = receiver['vm_receive_ns'] - source['source_start_ns']
                        row.update(receiver)
                        row.update({
                            'estimated_ms': (delta - correction['offset_ns']) / 1e6,
                            'lower_ms': (delta - correction['high_ns']) / 1e6,
                            'upper_ms': (delta - correction['low_ns']) / 1e6,
                            'hash_match': source['sha256'] == receiver['sha256'],
                        })
                    if (run, seq) in base.NOTICES:
                        row['receipt_rtt_ms'] = (base.NOTICES[run, seq] - source['source_start_ns']) / 1e6
                    if 'ack_ns' in source:
                        row['ack_ms'] = (source['ack_ns'] - source['source_start_ns']) / 1e6
                    observed.append(row)
                main_rows = [r for r in observed if r['phase'] == 'measured']
                warm_rows = [r for r in observed if r['phase'] == 'warmup']
                result.update({
                    'boot': boot, 'calibration_pre': pre, 'calibration_post': post,
                    'rows': main_rows, 'warmup_rows': warm_rows, 'vm_receipts': received['rows'],
                    'duplicates': duplicates, 'collector_health_start': health_start,
                    'collector_health_end': health_end,
                    'source_gap_before_main_ms': (ledger[0]['source_start_ns'] - ledger[-case['warmup_count']]['source_start_ns']) / 1e6,
                    'source_phase_order': ['connect', 'calibrate', 'warmup', case['profile'], 'drain', 'calibrate'],
                    'source_wait_strategy': 'sleep_then_spin_last_10ms',
                })
                await adapter.close()
                closed_errors = list(adapter.errors)
                result['adapter_errors'] = closed_errors
                adapter = None
                errors = closed_errors + received.get('errors', []) + health_end['errors']
                if duplicates or errors or len(observed) != case['warmup_count'] + case['measured_count']:
                    raise RuntimeError('case_integrity_failed')
                if any(not r.get('hash_match') or r.get('payload_bytes') != r['size'] for r in observed):
                    raise RuntimeError('case_integrity_failed')
                result.update({'status': 'valid', 'errors': [],
                               'estimated_ms': distribution([r['estimated_ms'] for r in main_rows])})
            except Exception as exc:
                result.update({'status': 'invalid', 'error_type': type(exc).__name__,
                               'error_code': str(exc) if str(exc).replace('_', '').isalnum() else 'details_suppressed',
                               'partial_source_ledger': list(ledger.values()),
                               'failure_lateness_ns': getattr(exc, 'lateness_ns', None),
                               'failure_seq': getattr(exc, 'seq', None),
                               'calibration_pre': pre, 'calibration_post': post,
                               'adapter_errors': list(adapter.errors) if adapter else result.get('adapter_errors', [])})
            finally:
                if all_jobs:
                    for job in all_jobs:
                        if not job.done():
                            job.cancel()
                    await asyncio.gather(*all_jobs, return_exceptions=True)
                if adapter is not None:
                    try:
                        await adapter.close()
                    except Exception:
                        result['adapter_close_failed'] = True
                notices.cancel()
                await asyncio.gather(notices, return_exceptions=True)
    path = save_attempt(output, case, run, result)
    print(json.dumps({'case_id': case['case_id'], 'status': result['status'],
                      'output_file': path.name, 'estimated_ms': result.get('estimated_ms')}), flush=True)
    return result['status'] == 'valid'


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--case-id')
    parser.add_argument('--execute', action='store_true')
    parser.add_argument('--expected-experiment')
    parser.add_argument('--output-dir', type=Path, default=Path('/out/controlled'))
    args = parser.parse_args()
    cases = build_cases(include_resume=True)
    if not args.execute:
        if args.case_id:
            case = next((c for c in cases if c['case_id'] == args.case_id), None)
            if case is None:
                parser.error('unknown case-id')
            print(json.dumps({'dry_run': True, 'cloud_access': False, 'case': case}))
        else:
            print(json.dumps({'dry_run': True, 'cloud_access': False, **validate_plan(cases)}))
        return
    if not args.case_id or not args.expected_experiment:
        parser.error('--execute requires --case-id and --expected-experiment')
    case = next((c for c in cases if c['case_id'] == args.case_id), None)
    if case is None:
        parser.error('unknown case-id')
    try:
        valid = asyncio.run(execute(case, args))
    except Exception as exc:
        result = {'schema_version': 2, 'case': case, 'status': 'invalid',
                  'phase': 'before_schedule', 'error_type': type(exc).__name__}
        path = save_attempt(args.output_dir, case, 'preflight-' + uuid.uuid4().hex[:12], result)
        print(json.dumps({'case_id': case['case_id'], 'status': 'invalid', 'error_type': type(exc).__name__,
                          'output_file': path.name}))
        raise SystemExit(1)
    raise SystemExit(0 if valid else 1)


if __name__ == '__main__':
    main()
