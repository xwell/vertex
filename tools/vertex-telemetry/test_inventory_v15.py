"""Inventory metadata is additive; observe never pretends to execute low-frequency retirement."""
import copy
import json
from pathlib import Path
import subprocess
import tempfile
import time
import unittest

from planning import aggregate_planning
from replay import DEFAULT_VARIANTS, VARIANTS, run_worker

ROOT = Path(__file__).resolve().parent.parent
if not (ROOT / 'policy-tools.cjs').exists():
    ROOT = ROOT / 'buffer-policy'


class InventoryTelemetryTests(unittest.TestCase):
    def test_old_logs_are_unknown_and_new_summary_counts_are_not_successes(self):
        old = aggregate_planning([{'reclaimPlanning': {}, 'window': {}}])
        self.assertIsNone(old['latestInventoryRetirement'])
        self.assertEqual(old['inventoryReturns'], 0)
        logs = [{'reclaimPlanning': {}, 'inventoryRetirement': {'selected': True},
                 'window': {'inventorySelections': 7, 'inventoryReturns': 1,
                            'inventoryQualifiedOccurrences': 22, 'inventoryEligibleOccurrences': 10}},
                {'reclaimPlanning': {}, 'inventoryRetirement': {'selected': False},
                 'window': {'inventorySelections': 2, 'inventoryReturns': 0}}]
        result = aggregate_planning(logs)
        self.assertEqual(result['inventorySelections'], 9)
        self.assertEqual(result['inventoryReturns'], 1)
        self.assertEqual(result['inventoryQualifiedOccurrences'], 22)
        self.assertEqual(result['inventoryEligibleOccurrences'], 10)
        self.assertEqual(result['latestInventoryRetirement'], {'selected': False})
        self.assertNotIn('inventorySuccesses', result)


class InventoryReplayTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        code = """
const {render,merge}=require('./policy-tools.cjs');
const cfg=require('./inventory-v15-profile.cjs');
console.log(JSON.stringify({trial:render(merge(cfg,{inventoryRetirement:{maxCompleted:3,resumeCompleted:1,
 coldSeconds:120,ratioBonusSeconds:0,maxRatioBonusSeconds:60,maxEvidenceGapSeconds:30}})),
 production:render(cfg),old:render({})}));
"""
        cls.policies = json.loads(subprocess.check_output(['node', '-e', code], cwd=ROOT, text=True))

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'input.jsonl'

    def write_input(self, name, variants):
        ts = 1800000000
        policy = self.policies[name]
        header = {'type': 'header', 'from': ts, 'to': ts + 180, 'variants': variants,
                  'aliases': {'test': 'synthetic'}, 'fallbackCrons': {'test': '*/20 * * * * *'},
                  'policies': {'p': {'code': policy['code'], 'profile': policy['config'],
                                     'build': policy['build'], 'scheduling': {}}}}
        tasks = {str(i) * 40: {'name': 'group' + str(i // 2), 'category': 'FREE',
                 'tracker': 'example.invalid', 'state': 'stalledUP', 'size': 2**30,
                 'total_size': 2**30, 'completed': 2**30, 'progress': 1, 'uploaded': 0,
                 'downloaded': 2**30, 'upspeed': 0, 'dlspeed': 0, 'added_on': ts - 172800,
                 'completion_on': ts - 86400, 'seeding_time': 86400,
                 'bufferStorage': {'known': True, 'sharedPeers': 1}} for i in range(4)}
        lines = [header]
        for i in range(10):
            lines.append({'clientId': 'test', 'pollId': i + 1, 'ts': ts + i * 20, 'policyId': 'p',
                          'full': True, 'frame': {'torrents': copy.deepcopy(tasks), 'removed': [],
                          'server': {'free_space_on_disk': 1000 * 2**30, 'up_info_speed': 0,
                                     'dl_info_speed': 0, 'queued_io_jobs': 0,
                                     'read_cache_overload': 0, 'write_cache_overload': 0}}})
        self.path.write_text(''.join(json.dumps(x) + '\n' for x in lines))

    def test_real_inventory_candidate_metadata_and_optional_ablation(self):
        self.write_input('trial', ['baseline', 'inventory_off'])
        baseline = run_worker(self.path, 'baseline', time.monotonic() + 10)['clients'][0]
        self.assertGreater(baseline['inventorySelections'], 0)
        candidate = baseline['firstCandidates'][0]
        self.assertEqual(candidate['reason'], 'inventory-cold-completed')
        self.assertEqual(candidate['inventoryRetirement']['requiredQuietSeconds'], 120)
        self.assertEqual(candidate['storage']['directReclaimBytes'], 0)
        self.assertEqual(candidate['inventoryState']['issuedLast24h'], 0)
        self.assertNotIn('inventoryReturns', baseline)
        off = run_worker(self.path, 'inventory_off', time.monotonic() + 10)['clients'][0]
        self.assertEqual(off['candidateOccurrences'], 0)
        self.assertEqual(off['variantProfiles'][0]['changes'],
                         {'inventoryRetirement.enabled': {'before': True, 'after': False}})

    def test_short_replay_does_not_reconstruct_a_day_of_cold_evidence(self):
        self.write_input('production', ['baseline'])
        result = run_worker(self.path, 'baseline', time.monotonic() + 10)
        self.assertEqual(result['clients'][0]['inventorySelections'], 0)
        self.assertEqual(result['clients'][0]['candidateOccurrences'], 0)
        self.assertTrue(any('24至36小时' in c for c in result['caveats']))

    def test_inventory_off_rejects_a_profile_without_enabled_inventory(self):
        self.write_input('old', ['inventory_off'])
        with self.assertRaisesRegex(RuntimeError, 'requires enabled inventoryRetirement'):
            run_worker(self.path, 'inventory_off', time.monotonic() + 10)
        self.assertEqual(len(DEFAULT_VARIANTS), 4)
        self.assertIn('inventory_off', VARIANTS)

    def test_inventory_batch_and_full_call_reference_have_identical_candidates_and_summaries(self):
        self.write_input('trial', ['baseline'])
        fast = run_worker(self.path, 'baseline', time.monotonic() + 10)['clients']
        command = ['node', '--jitless', '--max-old-space-size=128', '--max-semi-space-size=16',
                   str(Path(__file__).with_name('replay.cjs')), '--variant', 'baseline',
                   '--reference-all-calls', '--reference-global-lookups']
        with self.path.open('rb') as f:
            ref = json.loads(subprocess.check_output(command, stdin=f, timeout=10))['clients']
        ref[0]['evaluationMode'] = fast[0]['evaluationMode']
        self.assertEqual(fast, ref)


if __name__ == '__main__':
    unittest.main()
