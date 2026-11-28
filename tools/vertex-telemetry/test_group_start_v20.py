"""Group-start shadow admission metadata; no true/success or freed-space simulation."""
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


class GroupStartTests(unittest.TestCase):
    def test_aggregation_keeps_deferrals_separate_from_changed_candidates_and_returns(self):
        gs = {'checked': True, 'deferredGroups': 4, 'changed': False, 'examples': []}
        x = aggregate_planning([{'reclaimPlanning': {}, 'groupStartAdmission': gs,
                                'window': {'groupStartCheckedEvaluations': 1, 'groupStartDeferredGroups': 4,
                                           'groupStartChangedEvaluations': 0}}])
        self.assertEqual(x['groupStartDeferredGroups'], 4)
        self.assertEqual(x['groupStartChangedEvaluations'], 0)
        self.assertEqual(x['latestGroupStartAdmission'], gs)
        self.assertNotIn('groupStartReturns', x)
        self.assertNotIn('groupStartSuccesses', x)

    def test_short_synthetic_frame_transport_explicit_ablation_and_full_reference(self):
        js = """
const fs=require('fs');const {merge,render}=require('./policy-tools.cjs');
const cfg=merge(merge(require('./v12-profile.cjs'),require('./v20-profile.cjs')),
 {maxDelete:1,executionGuard:{enabled:true},precriticalReclaim:{enabled:true},
 reclaimPlanning:{enabled:true},smallDeficitPlanning:{enabled:true},sharedGroupReclaim:{enabled:true},
 recoveryGroupFallback:{enabled:true,allowInsufficientDirect:true},
 disk:{lowGiB:50,criticalGiB:35,recoverGiB:60,dynamicReserve:false},logging:{enabled:false}});
console.log(JSON.stringify(render(cfg)));
"""
        p = json.loads(subprocess.check_output(['node', '-e', js], cwd=POLICY, text=True))
        start = 1800000000
        lines = [{'type': 'header', 'from': start, 'to': start + 260,
                  'variants': ['baseline', 'group_start_off', 'recovery_large_group_off'],
                  'aliases': {'test': 'synthetic'}, 'fallbackCrons': {'test': '*/20 * * * * *'},
                  'policies': {'p': {'code': p['code'], 'profile': p['config'], 'build': p['build'], 'scheduling': {}}}}]
        for i, seconds in enumerate(range(0, 261, 20)):
            tasks = {}
            for h, name, size, speed, peers in [('a', 'shared', 2, 0, 1), ('b', 'shared', 2, 0, 1),
                    ('tiny', 'tiny', .1, 0, 0), ('direct', 'direct', 8, 144 * 1024, 0)]:
                tasks[h] = {'name': name, 'category': 'FREE', 'tracker': 'example.invalid', 'state': 'stalledUP',
                    'size': size * 2**30, 'completed': size * 2**30, 'progress': 1, 'uploaded': seconds * speed,
                    'downloaded': size * 2**30, 'upspeed': speed, 'dlspeed': 0, 'added_on': start - 86400,
                    'completion_on': start - 3600, 'bufferStorage': {'known': True, 'sharedPeers': peers}}
            free = 100 if seconds < 100 else 49 - (seconds - 100) / 20 * .02
            lines.append({'clientId': 'test', 'pollId': i + 1, 'ts': start + seconds, 'policyId': 'p', 'full': True,
                'frame': {'torrents': tasks, 'removed': [], 'server': {'free_space_on_disk': free * 2**30,
                    'up_info_speed': 100 * 2**20, 'dl_info_speed': 0, 'queued_io_jobs': 0,
                    'read_cache_overload': 0, 'write_cache_overload': 0}}})
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'input.jsonl'
            path.write_text(''.join(json.dumps(v) + '\n' for v in lines))
            fast = run_worker(path, 'baseline', time.monotonic() + 15)['clients']
            off = run_worker(path, 'group_start_off', time.monotonic() + 15)['clients'][0]
            with path.open('rb') as stream:
                full = json.loads(subprocess.check_output(['node', '--jitless', '--max-old-space-size=128',
                    '--max-semi-space-size=16', str(Path(__file__).with_name('replay.cjs')), '--variant', 'baseline',
                    '--reference-all-calls', '--reference-global-lookups'], stdin=stream, timeout=15))['clients']
            full[0]['evaluationMode'] = fast[0]['evaluationMode']
            self.assertEqual(fast, full)
            self.assertGreater(fast[0]['groupStartChangedEvaluations'], 0)
            self.assertEqual(off.get('groupStartChangedEvaluations', 0), 0)
            self.assertNotIn('groupStartReturns', fast[0])
            example = fast[0]['groupStartExamples'][0]
            self.assertTrue(example['changed'])
            self.assertEqual(example['selectedHash'], 'tiny')
            self.assertLessEqual(len(example['examples']), 3)
            self.assertNotIn('/private', json.dumps(example))
            with self.assertRaisesRegex(RuntimeError, 'requires recovery large'):
                run_worker(path, 'recovery_large_group_off', time.monotonic() + 15)
            # Check that a separate P2-only capture cannot silently disable its parent either.
            lines[0]['policies']['p']['profile']['recoveryTailReclaim']['enabled'] = False
            path.write_text(''.join(json.dumps(v) + '\n' for v in lines))
            with self.assertRaisesRegex(RuntimeError, 'group start admission requires'):
                run_worker(path, 'recovery_large_group_off', time.monotonic() + 15)


if __name__ == '__main__':
    unittest.main()
