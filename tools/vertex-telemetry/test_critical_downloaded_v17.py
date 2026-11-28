"""V17 immediate critical ordering is observable, not a claim of executed deletion."""
import json
from pathlib import Path
import subprocess
import tempfile
import time
import unittest

from planning import aggregate_planning
from replay import run_worker

POLICY = Path(__file__).resolve().parent.parent / 'buffer-policy'
if not (POLICY / 'policy-tools.cjs').exists():
    POLICY = Path(__file__).resolve().parent.parent


class DownloadedCriticalTests(unittest.TestCase):
    def test_aggregate_keeps_selection_true_and_success_distinct(self):
        old = aggregate_planning([{'reclaimPlanning': {}, 'window': {}}])
        self.assertIsNone(old['latestCriticalDownloadedReclaim'])
        self.assertEqual(old['criticalDownloadedReturns'], 0)
        result = aggregate_planning([{'reclaimPlanning': {}, 'criticalDownloadedReclaim': {'active': True},
                                     'window': {'criticalDownloadedEvaluations': 10,
                                                'criticalDownloadedSelections': 8,
                                                'criticalDownloadedReturns': 2}}])
        self.assertEqual(result['criticalDownloadedSelections'], 8)
        self.assertEqual(result['criticalDownloadedReturns'], 2)
        self.assertNotIn('criticalDownloadedSuccesses', result)

    def test_replay_uses_recorded_unique_storage_without_inventing_private_paths_or_actions(self):
        code = """
const {render}=require('./policy-tools.cjs');
console.log(JSON.stringify(render({maxDelete:1,executionGuard:{enabled:true},
 criticalDownloadedReclaim:{enabled:true},disk:{lowGiB:50,criticalGiB:35,recoverGiB:60},
 logging:{enabled:false}})));
"""
        p = json.loads(subprocess.check_output(['node', '-e', code], cwd=POLICY, text=True))
        ts = 1800000000
        header = {'type': 'header', 'from': ts, 'to': ts + 200, 'variants': ['baseline'],
                  'aliases': {'test': 'synthetic'}, 'fallbackCrons': {'test': '*/20 * * * * *'},
                  'policies': {'p': {'code': p['code'], 'profile': p['config'], 'build': p['build'], 'scheduling': {}}}}
        tasks = {}
        for h, size, completed, progress, state in [('tiny', .2, .2, 1, 'stalledUP'),
                                                   ('partial', 200, 40, .2, 'stalledDL')]:
            tasks[h] = {'name': h, 'category': 'FREE', 'tracker': 'example.invalid', 'state': state,
                        'size': int(size * 2**30), 'completed': int(completed * 2**30), 'progress': progress,
                        'uploaded': 0, 'downloaded': int(completed * 2**30), 'upspeed': 0, 'dlspeed': 0,
                        'added_on': ts - 86400, 'completion_on': ts - 7200 if progress == 1 else 0,
                        'bufferStorage': {'known': True, 'sharedPeers': 0}}
        lines = [header]
        for i in range(10):
            lines.append({'clientId': 'test', 'pollId': i + 1, 'ts': ts + i * 20, 'policyId': 'p',
                          'full': True, 'frame': {'torrents': tasks, 'removed': [], 'server': {
                              'free_space_on_disk': 34 * 2**30, 'up_info_speed': 100 * 2**20,
                              'dl_info_speed': 0, 'queued_io_jobs': 0, 'read_cache_overload': 0,
                              'write_cache_overload': 0}}})
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'input.jsonl'
            path.write_text(''.join(json.dumps(x) + '\n' for x in lines))
            fast = run_worker(path, 'baseline', time.monotonic() + 15)['clients']
            with path.open('rb') as f:
                full = json.loads(subprocess.check_output([
                    'node', '--jitless', '--max-old-space-size=128', '--max-semi-space-size=16',
                    str(Path(__file__).with_name('replay.cjs')), '--variant', 'baseline',
                    '--reference-all-calls', '--reference-global-lookups'], stdin=f, timeout=15))['clients']
        full[0]['evaluationMode'] = fast[0]['evaluationMode']
        self.assertEqual(fast, full)
        result = fast[0]
        self.assertEqual(result['criticalDownloadedSelections'], 10)
        self.assertEqual(result['firstCandidates'][0]['hash'], 'partial')
        self.assertEqual(result['firstCandidates'][0]['firstCandidateAt'], ts)
        self.assertEqual(result['firstCandidates'][0]['criticalDownloadedReclaim']['downloadedBytes'], 40 * 2**30)
        self.assertNotIn('criticalDownloadedReturns', result)
        self.assertNotIn('guardIdentity', json.dumps(result))


if __name__ == '__main__':
    unittest.main()
