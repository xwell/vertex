"""Tail evidence serialization/variant controls; candidates are not real deletions."""
import copy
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


class RecoveryTailTests(unittest.TestCase):
    def test_counters_and_latest_do_not_claim_success(self):
        state = {'selected': True, 'targetGiB': 1, 'maxOvershootGiB': 2}
        result = aggregate_planning([{'reclaimPlanning': {}, 'recoveryTailReclaim': state,
                                     'window': {'recoveryTailEvaluations': 3, 'recoveryTailSelections': 2,
                                                'recoveryTailReturns': 1}}])
        self.assertEqual(result['latestRecoveryTailReclaim'], state)
        self.assertEqual(result['recoveryTailSelections'], 2)
        self.assertEqual(result['recoveryTailReturns'], 1)
        self.assertNotIn('recoveryTailSuccesses', result)

    def test_short_fixture_reference_and_explicit_ablation(self):
        js = """
const {render,merge}=require('./policy-tools.cjs');
console.log(JSON.stringify(render(merge(require('./v19-profile.cjs'),{
 maxDelete:1,executionGuard:{enabled:true},precriticalReclaim:{enabled:true},recoveryLargeReclaim:{enabled:true},
 reclaimPlanning:{enabled:true},smallDeficitPlanning:{enabled:true},
 disk:{lowGiB:50,criticalGiB:35,recoverGiB:60,dynamicReserve:false},logging:{enabled:false}}))));
"""
        p = json.loads(subprocess.check_output(['node', '-e', js], cwd=POLICY, text=True))
        start = 1800000000
        lines = [{'type': 'header', 'from': start, 'to': start + 320,
                  'variants': ['baseline', 'recovery_tail_off'], 'aliases': {'test': 'synthetic'},
                  'fallbackCrons': {'test': '*/20 * * * * *'},
                  'policies': {'p': {'code': p['code'], 'profile': p['config'], 'build': p['build'], 'scheduling': {}}}}]
        for i, seconds in enumerate(range(0, 321, 20)):
            free = 100 if seconds < 100 else 49 if seconds <= 220 else 59.8
            torrents = {}
            for name, size, speed in [('tiny', .1, 0), ('useful', 2, 80 * 1024)]:
                torrents[name] = {'name': name, 'category': 'FREE', 'tracker': 'example.invalid',
                    'state': 'stalledUP', 'size': size * 2**30, 'completed': size * 2**30, 'progress': 1,
                    'uploaded': speed * seconds, 'downloaded': size * 2**30, 'upspeed': speed, 'dlspeed': 0,
                    'added_on': start - 86400, 'completion_on': start - 3600,
                    'bufferStorage': {'known': True, 'sharedPeers': 0}}
            lines.append({'clientId': 'test', 'pollId': i + 1, 'ts': start + seconds, 'policyId': 'p', 'full': True,
                'frame': {'torrents': torrents, 'removed': [], 'server': {'free_space_on_disk': free * 2**30,
                    'up_info_speed': 100 * 2**20, 'dl_info_speed': 0, 'queued_io_jobs': 0,
                    'read_cache_overload': 0, 'write_cache_overload': 0}}})
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'input.jsonl'
            path.write_text(''.join(json.dumps(v) + '\n' for v in lines))
            fast = run_worker(path, 'baseline', time.monotonic() + 20)['clients']
            off = run_worker(path, 'recovery_tail_off', time.monotonic() + 20)['clients'][0]
            with path.open('rb') as f:
                full = json.loads(subprocess.check_output(['node', '--jitless', '--max-old-space-size=128',
                    '--max-semi-space-size=16', str(Path(__file__).with_name('replay.cjs')), '--variant', 'baseline',
                    '--reference-all-calls', '--reference-global-lookups'], stdin=f, timeout=20))['clients']
            full[0]['evaluationMode'] = fast[0]['evaluationMode']
            self.assertEqual(fast, full)
            self.assertGreater(fast[0]['recoveryTailSelections'], 0)
            self.assertNotIn('recoveryTailReturns', fast[0])
            self.assertEqual(off.get('recoveryTailSelections', 0), 0)
            metadata = fast[0]['recoveryTailExamples'][0]
            self.assertLessEqual(metadata['maxDirectGiB'], 6)
            self.assertLess(metadata['selectedCost'], metadata['baselineCost'] * .8)
            # An explicit tail ablation cannot silently relax its parent prerequisite.
            incompatible = copy.deepcopy(lines)
            incompatible[0]['variants'] = ['recovery_large_off']
            path.write_text(''.join(json.dumps(v) + '\n' for v in incompatible))
            with self.assertRaisesRegex(RuntimeError, 'requires recovery large'):
                run_worker(path, 'recovery_large_off', time.monotonic() + 20)


if __name__ == '__main__':
    unittest.main()
