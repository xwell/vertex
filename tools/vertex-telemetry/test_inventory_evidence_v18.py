"""V18 scheduling metadata and crafted jitter input, not historical Vertex timing or real retirement."""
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


class EvidenceCadenceTests(unittest.TestCase):
    def test_aggregation_preserves_target_gap_headroom_and_unknown_stock(self):
        inv = {'evidenceIntervalSeconds': 30, 'maxEvidenceGapSeconds': 90,
               'evidenceHeadroomSeconds': 60, 'stockKnown': False,
               'managedCompleted': None, 'qualified': None, 'progress': None}
        result = aggregate_planning([{'reclaimPlanning': {}, 'inventoryRetirement': inv, 'window': {}}])
        self.assertEqual(result['latestInventoryRetirement'], inv)
        self.assertEqual(result['inventoryReturns'], 0)
        self.assertNotIn('inventorySuccesses', result)

    def test_crafted_jitter_fixture_keeps_new_cadence_metadata_and_full_call_equivalence(self):
        # Shortened quiet/count thresholds ONLY for fast serialization coverage.
        # Actual24h/15h and50h350-task budget lifecycles are tested in the Node suite.
        js = """
const {render,merge}=require('./policy-tools.cjs');
console.log(JSON.stringify(render(merge(require('./inventory-v15-profile.cjs'),{
 inventoryRetirement:{maxCompleted:3,resumeCompleted:1,coldSeconds:120,ratioBonusSeconds:0},
 logging:{enabled:false}}))));
"""
        p = json.loads(subprocess.check_output(['node', '-e', js], cwd=POLICY, text=True))
        ts = 1800000000
        header = {'type': 'header', 'from': ts, 'to': ts + 200, 'variants': ['baseline'],
                  'aliases': {'test': 'synthetic'},
                  # Per-second test cron exercises each CRAFTED endpoint; production cron is not changed.
                  'fallbackCrons': {'test': '*/1 * * * * *'},
                  'policies': {'p': {'code': p['code'], 'profile': p['config'],
                                     'build': p['build'], 'scheduling': {}}}}
        tasks = {str(i) * 40: {'name': 'group' + str(i // 2), 'category': 'FREE',
                 'tracker': 'example.invalid', 'state': 'stalledUP', 'size': 2**30,
                 'completed': 2**30, 'progress': 1, 'uploaded': 0, 'downloaded': 2**30,
                 'upspeed': 0, 'dlspeed': 0, 'added_on': ts - 172800,
                 'completion_on': ts - 86400, 'seeding_time': 86400,
                 'bufferStorage': {'known': True, 'sharedPeers': 1}} for i in range(4)}
        lines = [header]
        for i, seconds in enumerate([0, 20, 39, 99, 119, 139]):
            lines.append({'clientId': 'test', 'pollId': i + 1, 'ts': ts + seconds, 'policyId': 'p',
                          'full': True, 'frame': {'torrents': tasks, 'removed': [], 'server': {
                              'free_space_on_disk': 1000 * 2**30, 'up_info_speed': 0,
                              'dl_info_speed': 0, 'queued_io_jobs': 0,
                              'read_cache_overload': 0, 'write_cache_overload': 0}}})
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
        candidate = fast[0]['firstCandidates'][0]
        self.assertEqual(candidate['reason'], 'inventory-cold-completed')
        self.assertEqual(candidate['firstCandidateAt'], ts + 139)
        self.assertEqual(candidate['inventoryState']['evidenceIntervalSeconds'], 30)
        self.assertEqual(candidate['inventoryState']['maxEvidenceGapSeconds'], 90)
        self.assertEqual(candidate['inventoryState']['evidenceHeadroomSeconds'], 60)
        self.assertEqual(candidate['inventoryState']['diagnostics']['globalResetEvents'], 0)
        self.assertNotIn('inventoryReturns', fast[0])


if __name__ == '__main__':
    unittest.main()
