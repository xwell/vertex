#!/usr/bin/env python3
"""Replay stored, sanitized qB frames against captured policy versions in Node VMs."""
import argparse
import collections
import copy
import datetime as dt
import fcntl
import json
from pathlib import Path
import signal
import sqlite3
import subprocess
import tempfile
import time
import zlib

from collector import DEFAULT_CONFIG, dumps, number
import replay_status

# Four routine comparisons keep the six-hour/two-client job inside the unchanged 540s/20% CPU budget.
# Other explicit variants remain available for bounded, client-scoped investigations.
DEFAULT_VARIANTS = ['baseline', 'fast90_normal90', 'normal150_unknown180', 'previous_finish']
VARIANTS = DEFAULT_VARIANTS + ['normal120', 'normal_finish15', 'fast90', 'normal150',
                               'recent_evidence_off', 'confirmation_v11', 'recovery_large_off',
                               'recovery_group_off', 'recovery_large_group_off', 'recovery_insufficient_off', 'inventory_off',
                               'critical_capacity_off', 'group_phase_off', 'recovery_tail_off', 'group_start_off']


def remaining(deadline):
    seconds = deadline - time.monotonic()
    if seconds <= 0:
        raise TimeoutError('replay total wall-clock budget exceeded')
    return seconds


ANNOTATION_CACHE_LIMIT = 4096


def annotate_outcomes(db, result, end, deadline=None, *, use_cache=True):
    """Memoize identical lookups within this fixed read transaction; never invent removed futures."""
    started = time.monotonic()
    cache = collections.OrderedDict()
    stats = {'candidates': 0, 'cacheHits': 0, 'cacheMisses': 0, 'capacity': ANNOTATION_CACHE_LIMIT,
             'enabled': use_cache}

    def resolve(client_id, candidate):
        at = candidate['firstCandidateAt']
        matches = list(db.execute('''SELECT id,ended_at,end_reason FROM runs WHERE client_id=? AND hash=?
          AND added_on=? AND first_seen<=? AND last_seen>=?''',
            (client_id, candidate['hash'], candidate['addedTime'], at + 1, at - 90)))
        outcome = {'observedFuture': {}}
        if len(matches) != 1:
            outcome['outcomeAssociation'] = 'unresolved-lifecycle'
            return outcome
        run = matches[0]
        outcome['runId'] = run['id']
        anchor = db.execute('SELECT ts,up,down FROM samples WHERE run_id=? AND ts<=? ORDER BY ts DESC LIMIT 1',
                            (run['id'], at + .001)).fetchone()
        if not anchor or at - anchor['ts'] > 90 or not all(number(anchor[k]) for k in ('up', 'down')):
            outcome['outcomeAssociation'] = 'missing-baseline'
            return outcome
        outcome['outcomeAssociation'] = 'observed-lifecycle'
        for minutes in (5, 15, 60):
            target = at + minutes * 60
            future = {'status': 'pending' if target > end else 'censored'}
            row = db.execute('SELECT ts,up,down FROM samples WHERE run_id=? AND ts>=? AND ts<=? ORDER BY ts LIMIT 1',
                             (run['id'], target, min(end, target + 90))).fetchone()
            if row and all(number(row[k]) and row[k] >= anchor[k] for k in ('up', 'down')):
                times = [r[0] for r in db.execute('SELECT ts FROM samples WHERE run_id=? AND ts BETWEEN ? AND ? ORDER BY ts',
                                                 (run['id'], anchor['ts'], row['ts']))]
                if not any(b - a > 90 for a, b in zip(times, times[1:])):
                    future = {'status': 'observed', 'uploadGiB': (row['up'] - anchor['up']) / 1024 ** 3,
                              'downloadGiB': (row['down'] - anchor['down']) / 1024 ** 3,
                              'sampleAt': row['ts'], 'baselineAt': anchor['ts']}
            if future['status'] == 'censored' and run['ended_at'] and run['ended_at'] < target:
                future['censorReason'] = run['end_reason']
            outcome['observedFuture'][str(minutes)] = future
        return outcome

    for client in result['clients']:
        for candidate in client['firstCandidates']:
            if deadline is not None:
                remaining(deadline)
            stats['candidates'] += 1
            key = (client['clientId'], candidate['hash'], candidate['addedTime'], candidate['firstCandidateAt'])
            if use_cache and key in cache:
                outcome = cache[key]
                cache.move_to_end(key)
                stats['cacheHits'] += 1
            else:
                outcome = resolve(client['clientId'], candidate)
                stats['cacheMisses'] += 1
                if use_cache:
                    cache[key] = outcome
                    if len(cache) > ANNOTATION_CACHE_LIMIT:
                        cache.popitem(last=False)
            # Variants must not share mutable report dictionaries; pending/censor/gap rules are unchanged.
            candidate.update(copy.deepcopy(outcome))
    result['outcomeAnnotation'] = {**stats, 'elapsedSeconds': time.monotonic() - started}


def compare_variants(result):
    comparisons = []
    for baseline in (c for c in result['clients'] if c['variant'] == 'baseline'):
        def key(c):
            return c['hash'], c.get('addedTime'), c['reason']
        initial = {key(c): c for c in baseline['firstCandidates']}
        for variant in (c for c in result['clients'] if c['clientId'] == baseline['clientId'] and c['variant'] != 'baseline'):
            alternative = {key(c): c for c in variant['firstCandidates']}
            differences = []
            for identity, original in initial.items():
                other = alternative.get(identity)
                delay = other['firstCandidateAt'] - original['firstCandidateAt'] if other else None
                if other is None or abs(delay) >= 1:
                    differences.append({'hash': original['hash'], 'name': original.get('name'), 'reason': original['reason'],
                        'baselineAt': original['firstCandidateAt'], 'alternativeAt': other['firstCandidateAt'] if other else None,
                        'delaySeconds': delay, 'baselineObservedFuture': original.get('observedFuture', {})})
            comparisons.append({'clientId': baseline['clientId'], 'alias': baseline['alias'], 'variant': variant['variant'],
                'baselineOnlyCandidates': len(initial.keys() - alternative.keys()),
                'alternativeOnlyCandidates': len(alternative.keys() - initial.keys()),
                'changedTimingOrEligibility': differences,
                'variantProfiles': variant.get('variantProfiles', []),
                'note': '没有后续候选不代表一定保留到最后；可能实际已被删掉、结束下载或退出观察区间。'})
    result['comparisons'] = comparisons


def run_worker(path, variant, deadline, worker_seconds=120):
    """Regular files prevent stdin/stdout pipe deadlock; wait covers the whole worker."""
    with path.open('rb') as source, tempfile.TemporaryFile(dir=path.parent) as output, tempfile.TemporaryFile(dir=path.parent) as errors:
        # Node 24 otherwise chooses ~1 MiB semi-spaces under the 512 MiB cgroup,
        # causing excessive GC at CPUQuota=20%; keep a bounded, explicit nursery.
        process = subprocess.Popen(['/usr/bin/node', '--jitless', '--max-old-space-size=128',
            '--max-semi-space-size=16', str(Path(__file__).with_name('replay.cjs')), '--variant', variant],
            stdin=source, stdout=output, stderr=errors)
        try:
            process.wait(timeout=min(worker_seconds, remaining(deadline)))
            if output.tell() > 16 * 1024 ** 2 or errors.tell() > 1024 ** 2:
                raise RuntimeError('replay worker output limit exceeded')
            errors.seek(0)
            if process.returncode:
                raise RuntimeError('replay worker failed: ' + errors.read(1000).decode('utf-8', 'replace'))
            output.seek(0)
            return json.load(output)
        except subprocess.TimeoutExpired as error:
            raise TimeoutError('replay worker wall-clock timeout') from error
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()


def replay(db, start, end, variants, aliases, fallback_crons, *, deadline=None, scratch_dir=None, progress=None,
           reference_export=False):
    deadline = time.monotonic() + 540 if deadline is None else deadline
    if not variants or len(variants) > 6 or len(set(variants)) != len(variants) or any(v not in VARIANTS for v in variants):
        raise ValueError('invalid replay variants')
    if not aliases or len(aliases) > 16 or end < start:
        raise ValueError('invalid replay clients/window')
    starts = {}
    for cid in aliases:
        row = db.execute('''SELECT max(p.ts) FROM frames f JOIN polls p ON p.id=f.poll_id
            WHERE p.client_id=? AND f.full_snapshot=1 AND p.ts<=?''', (cid, start - 1800)).fetchone()
        checkpoint = row[0]
        if checkpoint is None:
            checkpoint = db.execute('''SELECT min(p.ts) FROM frames f JOIN polls p ON p.id=f.poll_id
                WHERE p.client_id=? AND f.full_snapshot=1 AND p.ts<=?''', (cid, end)).fetchone()[0]
        if checkpoint is not None:
            starts[cid] = checkpoint
    if set(starts) != set(aliases):
        raise RuntimeError('missing replay checkpoints for configured clients')
    result = {'from': start, 'to': end, 'requestedVariants': variants, 'clients': [], 'frames': 0, 'checkpoints': starts,
              'availableWarmupSeconds': {cid: max(0, start - ts) for cid, ts in starts.items()},
              'missingInitialSeconds': {cid: max(0, ts - start) for cid, ts in starts.items()},
              'workerMetrics': [], 'caveats': [], 'inputBytes': 0, 'exportSeconds': 0,
              'execution': {'jitless': True, 'oldSpaceLimitMiB': 128, 'semiSpaceLimitMiB': 16,
                            'concurrency': 1, 'vmTimeoutMs': 2000,
                            'frameEncoding': 'inline-json' if reference_export else 'split-json-v1'}}
    total_jobs = len(starts) * len(variants)
    # Preserve the existing 30-minute warmup and policy semantics in this runtime-only fix.
    with tempfile.TemporaryDirectory(prefix='replay-work-', dir=scratch_dir) as temporary:
        for index, (cid, checkpoint) in enumerate(starts.items()):
            remaining(deadline)
            export_started = time.monotonic()
            policies = {r['id']: {**dict(r), 'profile': json.loads(r['profile']),
                'scheduling': json.loads(r['scheduling'] or '{}')} for r in db.execute('''
                SELECT id,build,profile,code,scheduling FROM policies WHERE id IN
                (SELECT DISTINCT policy_id FROM polls WHERE client_id=? AND ts BETWEEN ? AND ?)''', (cid, checkpoint, end))}
            path = Path(temporary) / str(index)
            with path.open('wb') as stream:
                header = {'type': 'header', 'from': start, 'to': end, 'variants': variants,
                    'policies': policies, 'aliases': {cid: aliases[cid]}, 'fallbackCrons': fallback_crons}
                if not reference_export:
                    header['frameEncoding'] = 'split-json-v1'
                stream.write((dumps(header) + '\n').encode('utf8'))
                if stream.tell() > 8 * 1024 ** 2:
                    raise RuntimeError('replay header limit exceeded')
                for r in db.execute('''SELECT p.id,p.client_id,p.ts,p.policy_id,f.full_snapshot,f.payload
                    FROM polls p JOIN frames f ON f.poll_id=p.id
                    WHERE p.client_id=? AND p.ts BETWEEN ? AND ? ORDER BY p.ts,p.id''', (cid, checkpoint, end)):
                    remaining(deadline)
                    raw = zlib.decompress(r['payload'])
                    meta = {'clientId': cid, 'pollId': r['id'], 'ts': r['ts'],
                            'policyId': r['policy_id'], 'full': bool(r['full_snapshot'])}
                    if reference_export:
                        line = (dumps({**meta, 'frame': json.loads(raw)}) + '\n').encode('utf8')
                    else:
                        # Collector frames are already sanitized compact JSON. Preserve the payload
                        # instead of parsing and rebuilding hundreds of MB of objects in Python.
                        # Metadata and payload remain separate strict JSON records, not raw splicing.
                        if b'\n' in raw or b'\r' in raw:
                            raw = dumps(json.loads(raw)).encode('utf8')  # legacy pretty JSON fallback
                        line = (dumps({'type': 'frame-meta', **meta}) + '\n').encode('utf8') + raw + b'\n'
                    if len(line) > 8 * 1024 ** 2:
                        raise RuntimeError('replay frame size limit exceeded')
                    stream.write(line)
                    result['frames'] += 1
                    if result['frames'] > 100000 or result['inputBytes'] + stream.tell() > 512 * 1024 ** 2:
                        raise RuntimeError('replay input budget exceeded')
                result['inputBytes'] += stream.tell()
            result['exportSeconds'] += time.monotonic() - export_started
            for variant in variants:
                if progress:
                    progress(len(result['workerMetrics']), total_jobs, cid, variant)
                output = run_worker(path, variant, deadline)
                clients = output.get('clients', [])
                if len(clients) != 1 or clients[0]['clientId'] != cid or clients[0]['variant'] != variant:
                    raise RuntimeError('incomplete replay worker result')
                result['clients'].extend(clients)
                result['workerMetrics'].append({'clientId': cid, 'variant': variant, **output['workerMetrics']})
                result['caveats'] = output['caveats']
            path.unlink()
        if progress:
            progress(total_jobs, total_jobs, None, None)
    if any(ts > start - 1800 for ts in starts.values()):
        result['caveats'].append('部分客户端不足 30 分钟前置历史；初段 EMA 和空间滞回可能与线上已有状态不同。')
    result['caveats'].append('本次仅修复回放运行链路，仍沿用 30 分钟预热；六小时零进度证据及跨 build 状态不能保证完整重建，须结合线上日志复核，不能用未出现候选推断线上不应删除。')
    remaining(deadline)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, default=DEFAULT_CONFIG)
    parser.add_argument('--hours', type=float, default=3)
    parser.add_argument('--variants', nargs='+', default=DEFAULT_VARIANTS, choices=VARIANTS)
    parser.add_argument('--clients', nargs='+', help='Explicit client IDs for version-specific comparisons; default all configured clients')
    parser.add_argument('--budget-seconds', type=float, default=540)
    parser.add_argument('--reference-outcomes', action='store_true', help='Disable bounded outcome lookup memoization for comparison')
    parser.add_argument('--reference-frame-export', action='store_true', help='Use original parse-and-reserialize frame export')
    args = parser.parse_args()
    if not 0 < args.hours <= 7 * 24:
        parser.error('hours must be 0..168')
    if not 1 <= args.budget_seconds <= 540 or len(args.variants) > 6 or len(set(args.variants)) != len(args.variants):
        parser.error('budget must be 1..540 seconds and 1..6 variants must be unique')
    if args.clients and len(set(args.clients)) != len(args.clients):
        parser.error('client IDs must be unique')
    config = json.loads(args.config.read_text())
    state = Path(config['state_dir'])
    directory = state / 'reports'
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    with (state / 'replay.lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit('another replay is running')
        replay_status.cleanup_workspaces(state)
        started = time.monotonic()
        deadline = started + args.budget_seconds
        end = time.time()
        start = end - args.hours * 3600
        status = replay_status.begin(directory, start, end, args.budget_seconds)
        db = None
        def interrupted(signum, frame):
            raise RuntimeError('replay interrupted by signal ' + str(signum))
        signal.signal(signal.SIGTERM, interrupted)
        signal.signal(signal.SIGINT, interrupted)
        try:
            db = sqlite3.connect('file:' + str(state / 'telemetry.sqlite') + '?mode=ro', uri=True, timeout=15)
            db.row_factory = sqlite3.Row
            db.execute('PRAGMA query_only=ON')
            db.execute('BEGIN')
            db.set_progress_handler(lambda: int(time.monotonic() >= deadline), 10000)
            aliases = {r['id']: r['alias'] for r in db.execute('SELECT * FROM clients')}
            if args.clients:
                if set(args.clients) - aliases.keys():
                    raise ValueError('unknown replay client IDs')
                aliases = {cid: aliases[cid] for cid in args.clients}
            manifest = json.loads(Path(config['manifest']).read_text())
            crons = {t['clientId']: t['deleteCron'] for t in manifest['targets']}
            first = db.execute('SELECT min(ts) FROM polls WHERE ok=1').fetchone()[0]
            if first is None:
                raise RuntimeError('no recorded successful polls')
            result = replay(db, max(first, start), end, args.variants, aliases, crons,
                deadline=deadline, scratch_dir=state,
                progress=lambda *values: replay_status.progress(directory, status, *values),
                reference_export=args.reference_frame_export)
            annotate_outcomes(db, result, end, deadline=deadline, use_cache=not args.reference_outcomes)
            compare_variants(result)
            remaining(deadline)
            result['elapsedSeconds'] = time.monotonic() - started
            name = 'replay-' + dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).strftime('%Y%m%d-%H%M%S') + '.json'
            replay_status.succeed(directory, status, result, name)
            print(json.dumps({'path': str(directory / name), 'frames': result['frames'],
                'jobs': len(result['workerMetrics']), 'elapsedSeconds': result['elapsedSeconds'],
                'peakWorkerRssKiB': max(w['peakRssKiB'] for w in result['workerMetrics'])}, ensure_ascii=False))
        except Exception as error:
            replay_status.fail(directory, status, str(error))
            raise
        finally:
            if db is not None:
                db.close()


if __name__ == '__main__':
    main()
