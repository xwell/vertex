"""V16 metadata and explicit ablations never pretend to execute a resource action."""
import json
from pathlib import Path
import subprocess
import tempfile
import time
import unittest

from planning import aggregate_planning
from replay import DEFAULT_VARIANTS, VARIANTS, run_worker

POLICY = Path(__file__).resolve().parent.parent / 'buffer-policy'
if not (POLICY / 'policy-tools.cjs').exists():
    POLICY = Path(__file__).resolve().parent.parent


class CapacityMetadataTests(unittest.TestCase):
    def test_old_logs_are_unknown_and_candidates_are_not_successes(self):
        old = aggregate_planning([{'reclaimPlanning': {}, 'window': {}}])
        self.assertIsNone(old['latestCriticalCapacityReclaim'])
        self.assertEqual(old['criticalCapacityReturns'], 0)
        logs = [{'reclaimPlanning': {}, 'criticalCapacityReclaim': {'selected': True},
                 'window': {'criticalCapacitySelections': 5, 'criticalCapacityReturns': 1,
                            'groupPhaseDeferredEvaluations': 2, 'groupPhaseDeferredGroups': 7}}]
        result = aggregate_planning(logs)
        self.assertEqual(result['criticalCapacitySelections'], 5)
        self.assertEqual(result['criticalCapacityReturns'], 1)
        self.assertEqual(result['groupPhaseDeferredGroups'], 7)
        self.assertEqual(result['latestCriticalCapacityReclaim'], {'selected': True})
        self.assertNotIn('criticalCapacitySuccesses', result)

    def test_unknown_inventory_counts_survive_aggregation_as_unknown(self):
        inv = {'stockKnown': False, 'completedCount': None, 'managedCompleted': None,
               'qualified': None, 'eligible': None, 'progress': None,
               'diagnostics': {'globalResetEvents': 1}}
        result = aggregate_planning([{'reclaimPlanning': {}, 'inventoryRetirement': inv, 'window': {}}])
        self.assertEqual(result['latestInventoryRetirement'], inv)


class CapacityReplayTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        code = """
const {render,merge}=require('./policy-tools.cjs');
const profile=merge(require('./v12-profile.cjs'),{maxDelete:1,executionGuard:{enabled:true},
 precriticalReclaim:{enabled:true},criticalLargeReclaim:{enabled:true},
 criticalCapacityReclaim:{enabled:true,safetyFloorGiB:5},
 disk:{lowGiB:50,criticalGiB:35,recoverGiB:60},logging:{enabled:false}});
console.log(JSON.stringify({on:render(profile),off:render(merge(profile,{criticalCapacityReclaim:{enabled:false}}))}));
"""
        cls.policies = json.loads(subprocess.check_output(['node', '-e', code], cwd=POLICY, text=True))

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'input.jsonl'

    def write_input(self, name='on', variants=None, critical=True):
        ts = 1800000000
        p = self.policies[name]
        header = {'type': 'header', 'from': ts, 'to': ts + 600,
                  'variants': variants or ['baseline'], 'aliases': {'test': 'synthetic'},
                  'fallbackCrons': {'test': '*/20 * * * * *'}, 'policies': {'p': {
                      'code': p['code'], 'profile': p['config'], 'build': p['build'], 'scheduling': {}}}}
        tasks = {}
        for h, size, completed, progress, state in [('tiny', .2, .2, 1, 'stalledUP'),
                                                       ('idle', 80, 40, .5, 'stalledDL')]:
            tasks[h] = {'name': h, 'category': 'FREE', 'tracker': 'example.invalid', 'state': state,
                        'size': int(size * 2**30), 'completed': int(completed * 2**30),
                        'progress': progress, 'uploaded': 0, 'downloaded': int(completed * 2**30),
                        'upspeed': 0, 'dlspeed': 0, 'added_on': ts - 86400,
                        'completion_on': ts - 7200 if progress == 1 else 0,
                        'bufferStorage': {'known': True, 'sharedPeers': 0}}
        lines = [header]
        for i in range(30):
            free = 100 if i < 5 or not critical else 34 - (i - 5)
            lines.append({'clientId': 'test', 'pollId': i + 1, 'ts': ts + i * 20, 'policyId': 'p',
                          'full': True, 'frame': {'torrents': tasks, 'removed': [], 'server': {
                              'free_space_on_disk': free * 2**30, 'up_info_speed': 100 * 2**20,
                              'dl_info_speed': 0, 'queued_io_jobs': 0,
                              'read_cache_overload': 0, 'write_cache_overload': 0}}})
        self.path.write_text(''.join(json.dumps(x) + '\n' for x in lines))

    def test_real_critical_candidate_and_explicit_single_switch_ablation(self):
        self.write_input(variants=['baseline', 'critical_capacity_off'])
        baseline = run_worker(self.path, 'baseline', time.monotonic() + 10)['clients'][0]
        self.assertGreater(baseline['criticalCapacitySelections'], 0)
        candidates = [c for c in baseline['firstCandidates'] if c.get('criticalCapacityReclaim')]
        self.assertEqual(candidates[0]['hash'], 'idle')
        self.assertEqual(candidates[0]['criticalCapacityReclaim']['lowUploadSeconds'], 120)
        self.assertNotIn('criticalCapacityReturns', baseline)
        off = run_worker(self.path, 'critical_capacity_off', time.monotonic() + 10)['clients'][0]
        self.assertEqual(off['criticalCapacitySelections'], 0)
        self.assertEqual(off['variantProfiles'][0]['changes'],
                         {'criticalCapacityReclaim.enabled': {'before': True, 'after': False}})

    def test_incompatible_old_or_disabled_profile_rejects_ablation(self):
        self.write_input('off', ['critical_capacity_off'])
        with self.assertRaisesRegex(RuntimeError, 'requires enabled criticalCapacityReclaim'):
            run_worker(self.path, 'critical_capacity_off', time.monotonic() + 10)

    def test_normal_space_cannot_use_a_critical_upgrade(self):
        self.write_input(critical=False)
        result = run_worker(self.path, 'baseline', time.monotonic() + 10)['clients'][0]
        self.assertEqual(result['criticalCapacitySelections'], 0)
        self.assertEqual(result['candidateOccurrences'], 0)

    def test_phase_ablation_requires_enabled_feature_and_routine_variants_stay_four(self):
        self.write_input(variants=['group_phase_off'])
        with self.assertRaisesRegex(RuntimeError, 'requires enabled groupPhaseGuard'):
            run_worker(self.path, 'group_phase_off', time.monotonic() + 10)
        self.assertEqual(len(DEFAULT_VARIANTS), 4)
        self.assertIn('critical_capacity_off', VARIANTS)
        self.assertIn('group_phase_off', VARIANTS)

    def test_batch_and_full_call_global_reference_match(self):
        self.write_input()
        fast = run_worker(self.path, 'baseline', time.monotonic() + 10)['clients']
        cmd = ['node', '--jitless', '--max-old-space-size=128', '--max-semi-space-size=16',
               str(Path(__file__).with_name('replay.cjs')), '--variant', 'baseline',
               '--reference-all-calls', '--reference-global-lookups']
        with self.path.open('rb') as f:
            full = json.loads(subprocess.check_output(cmd, stdin=f, timeout=10))['clients']
        full[0]['evaluationMode'] = fast[0]['evaluationMode']
        self.assertEqual(fast, full)


if __name__ == '__main__':
    unittest.main()
