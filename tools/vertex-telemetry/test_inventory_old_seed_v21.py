"""V21 serialization/observe reference coverage; not historical quiet reconstruction or real deletions."""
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


class OldSeedInventoryTelemetryTests(unittest.TestCase):
    def test_new_inventory_summary_is_additive_and_not_a_deletion_success(self):
        inv = {'policy': 'count-old-low-value', 'oldSeedMode': True, 'minSeedSeconds': 172800,
               'baseMinSeedSeconds': 54000, 'managedCompleted': 314, 'excludedCompleted': 2,
               'overLimit': 14, 'remainingToResume': 34, 'eligibleUnique': 1, 'eligibleShared': 109,
               'selected': True, 'issuedLast24h': 24}
        value = aggregate_planning([{'reclaimPlanning': {}, 'inventoryRetirement': inv,
                                    'window': {'inventorySelections': 3, 'inventoryReturns': 0}}])
        self.assertEqual(value['latestInventoryRetirement'], inv)
        self.assertEqual(value['inventorySelections'], 3)
        self.assertEqual(value['inventoryReturns'], 0)
        self.assertNotIn('inventorySuccesses', value)
        self.assertIsNone(aggregate_planning([])['latestInventoryRetirement'])


class OldSeedInventoryReplayTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        js = """
const {render,merge}=require('./policy-tools.cjs');
const full=merge(require('./inventory-v15-profile.cjs'),require('./inventory-old-seed-v21-profile.cjs'));
const unit={inventoryRetirement:{maxCompleted:3,resumeCompleted:1,coldSeconds:120,ratioBonusSeconds:0},
 logging:{enabled:false}};
console.log(JSON.stringify({unit:render(merge(full,unit)),production:render(merge(full,{
 inventoryRetirement:{maxCompleted:3,resumeCompleted:1}}))}));
"""
        cls.policies = json.loads(subprocess.check_output(['node', '-e', js], cwd=POLICY, text=True))

    def input_file(self, path, label='unit', variants=None):
        p = self.policies[label]
        ts = 1800000000
        header = {'type': 'header', 'from': ts, 'to': ts + 240,
                  'variants': variants or ['baseline'], 'aliases': {'test': 'synthetic'},
                  'fallbackCrons': {'test': '*/20 * * * * *'},
                  'policies': {'p': {'code': p['code'], 'profile': p['config'],
                                     'build': p['build'], 'scheduling': {}}}}
        # Unique hints intentionally have no native savePath; they are observe-only evidence.
        tasks = {str(i) * 40: {'name': 'unique-' + str(i), 'category': 'FREE',
                 'tracker': 'example.invalid', 'state': 'stalledUP', 'size': 2**30,
                 'completed': 2**30, 'progress': 1, 'uploaded': 0, 'downloaded': 2**30,
                 'upspeed': 0, 'dlspeed': 0, 'added_on': ts - 5 * 86400,
                 'completion_on': ts - 4 * 86400, 'seeding_time': 4 * 86400,
                 'bufferStorage': {'known': True, 'sharedPeers': 0}} for i in range(4)}
        lines = [header]
        for i in range(13):
            lines.append({'clientId': 'test', 'pollId': i + 1, 'ts': ts + i * 20, 'policyId': 'p',
                          'full': True, 'frame': {'torrents': tasks, 'removed': [], 'server': {
                              'free_space_on_disk': 1000 * 2**30, 'up_info_speed': 0,
                              'dl_info_speed': 0, 'queued_io_jobs': 0,
                              'read_cache_overload': 0, 'write_cache_overload': 0}}})
        path.write_text(''.join(json.dumps(x) + '\n' for x in lines))

    def test_unique_old_seed_shadow_metadata_and_inventory_off_ablation(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'input.jsonl'
            self.input_file(path, variants=['baseline', 'inventory_off'])
            baseline = run_worker(path, 'baseline', time.monotonic() + 15)['clients'][0]
            off = run_worker(path, 'inventory_off', time.monotonic() + 15)['clients'][0]
        self.assertGreater(baseline['inventorySelections'], 0)
        candidate = baseline['firstCandidates'][0]
        self.assertEqual(candidate['reason'], 'inventory-cold-completed')
        self.assertEqual(candidate['inventoryRetirement']['policy'], 'count-old-low-value')
        self.assertEqual(candidate['inventoryRetirement']['minSeedSeconds'], 172800)
        self.assertEqual(candidate['inventoryState']['eligibleUnique'], 4)
        self.assertEqual(candidate['inventoryState']['eligibleShared'], 0)
        self.assertEqual(candidate['inventoryState']['remainingToResume'], 3)
        self.assertEqual(candidate['inventoryState']['issuedLast24h'], 0)
        self.assertEqual(off['inventorySelections'], 0)
        self.assertNotIn('inventoryReturns', baseline)

    def test_full_call_and_optimized_replay_keep_identical_new_inventory_fields(self):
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

    def test_old_metadata_does_not_reconstruct_production24h_quiet_in_a_short_replay(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'input.jsonl'
            self.input_file(path, 'production')
            result = run_worker(path, 'baseline', time.monotonic() + 15)['clients'][0]
        self.assertEqual(result['inventoryQualifiedOccurrences'], 0)
        self.assertEqual(result['inventorySelections'], 0)
        self.assertEqual(result['candidateOccurrences'], 0)


if __name__ == '__main__':
    unittest.main()
