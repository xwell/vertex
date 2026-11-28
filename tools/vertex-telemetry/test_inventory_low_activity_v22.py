"""Bounded-transfer metadata and observe-only replay equivalence; not real deletions or quiet-history backfill."""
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


class LowActivityInventoryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        js = """
const {render,merge}=require('./policy-tools.cjs');
const full=merge(require('./inventory-v15-profile.cjs'),require('./inventory-low-activity-v22-profile.cjs'));
console.log(JSON.stringify({unit:render(merge(full,{inventoryRetirement:{maxCompleted:3,resumeCompleted:1,
 coldSeconds:120,ratioBonusSeconds:0,maxRatioBonusSeconds:0,lowActivity:{recentSeconds:300}},logging:{enabled:false}})),
 production:render(merge(full,{inventoryRetirement:{maxCompleted:3,resumeCompleted:1}}))}));
"""
        cls.policies = json.loads(subprocess.check_output(['node', '-e', js], cwd=POLICY, text=True))

    def input_file(self, path, label='unit'):
        p = self.policies[label]
        ts = 1800000000
        header = {'type': 'header', 'from': ts, 'to': ts + 400, 'variants': ['baseline', 'inventory_off'],
                  'aliases': {'test': 'synthetic'}, 'fallbackCrons': {'test': '*/20 * * * * *'},
                  'policies': {'p': {'code': p['code'], 'profile': p['config'], 'build': p['build'], 'scheduling': {}}}}
        lines = [header]
        for i in range(21):
            tasks = {str(n) * 40: {'name': 'unique-' + str(n), 'category': 'FREE', 'tracker': 'example.invalid',
                     'state': 'stalledUP', 'size': 2**30, 'completed': 2**30, 'progress': 1,
                     'uploaded': i * 20 * 1024, 'downloaded': 2**30 + i * 20 * 8, 'upspeed': 1024, 'dlspeed': 8,
                     'added_on': ts - 5 * 86400, 'completion_on': ts - 4 * 86400, 'seeding_time': 4 * 86400,
                     'bufferStorage': {'known': True, 'sharedPeers': 0}} for n in range(4)}
            lines.append({'clientId': 'test', 'pollId': i + 1, 'ts': ts + i * 20, 'policyId': 'p', 'full': True,
                          'frame': {'torrents': tasks, 'removed': [], 'server': {
                              'free_space_on_disk': 1000 * 2**30, 'up_info_speed': 4096, 'dl_info_speed': 32,
                              'queued_io_jobs': 0, 'read_cache_overload': 0, 'write_cache_overload': 0}}})
        path.write_text(''.join(json.dumps(x) + '\n' for x in lines))

    def test_small_actual_transfers_are_candidates_but_observe_never_issues_and_parent_ablation_is_valid(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'input.jsonl'
            self.input_file(path)
            baseline = run_worker(path, 'baseline', time.monotonic() + 15)['clients'][0]
            off = run_worker(path, 'inventory_off', time.monotonic() + 15)['clients'][0]
        self.assertGreater(baseline['inventorySelections'], 0)
        candidate = baseline['firstCandidates'][0]
        self.assertEqual(candidate['reason'], 'inventory-cold-completed')
        inv = candidate['inventoryRetirement']
        self.assertEqual(inv['evidenceMode'], 'bounded-transfer-v1')
        self.assertEqual(inv['quietSeconds'], 0)
        self.assertGreater(inv['trafficEvidence']['uploadedBytes'], 0)
        self.assertGreater(inv['trafficEvidence']['downloadedBytes'], 0)
        self.assertGreaterEqual(inv['lowContributionSeconds'], 120)
        self.assertEqual(candidate['inventoryState']['evidenceMode'], 'bounded-transfer-v1')
        self.assertEqual(candidate['inventoryState']['issuedLast24h'], 0)
        self.assertNotIn('inventoryReturns', baseline)
        self.assertEqual(off['inventorySelections'], 0)
        self.assertEqual(off['candidateOccurrences'], 0)

    def test_optimized_and_full_call_reference_agree_on_positive_transfer_counters(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'input.jsonl'
            self.input_file(path)
            fast = run_worker(path, 'baseline', time.monotonic() + 15)['clients']
            with path.open('rb') as input_stream:
                ref = json.loads(subprocess.check_output([
                    'node', '--jitless', '--max-old-space-size=128', '--max-semi-space-size=16',
                    str(Path(__file__).with_name('replay.cjs')), '--variant', 'baseline',
                    '--reference-all-calls', '--reference-global-lookups'], stdin=input_stream, timeout=15))['clients']
        ref[0]['evaluationMode'] = fast[0]['evaluationMode']
        self.assertEqual(fast, ref)
        self.assertGreater(fast[0]['inventorySelections'], 0)

    def test_old_completion_and_small_traffic_do_not_backfill_a_full24h_window(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'input.jsonl'
            self.input_file(path, 'production')
            result = run_worker(path, 'baseline', time.monotonic() + 15)['clients'][0]
        self.assertEqual(result['inventoryQualifiedOccurrences'], 0)
        self.assertEqual(result['inventorySelections'], 0)

    def test_aggregation_preserves_low_activity_policy_without_reporting_success(self):
        inv = {'evidenceMode': 'bounded-transfer-v1', 'lowActivity': {'enabled': True, 'maxUploadMiBPerDay': 1024},
               'progress': {'longestQuietSeconds': 0, 'longestLowContributionSeconds': 86400}, 'issuedLast24h': 0}
        out = aggregate_planning([{'reclaimPlanning': {}, 'inventoryRetirement': inv,
                                   'window': {'inventorySelections': 4, 'inventoryReturns': 0}}])
        self.assertEqual(out['latestInventoryRetirement'], inv)
        self.assertEqual(out['inventorySelections'], 4)
        self.assertEqual(out['inventoryReturns'], 0)
        self.assertNotIn('inventorySuccesses', out)


if __name__ == '__main__':
    unittest.main()
