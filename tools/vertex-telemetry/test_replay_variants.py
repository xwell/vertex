"""Exercise real policy validation, not a stub policy that ignores its config."""
import copy
import json
from pathlib import Path
import subprocess
import tempfile
import time
import unittest

from replay import DEFAULT_VARIANTS, VARIANTS, run_worker

ROOT = Path(__file__).resolve().parent.parent
if not (ROOT / 'policy-tools.cjs').exists():
    # Repository layout; production installation keeps these beside telemetry/.
    ROOT = ROOT / 'buffer-policy'


class ReplayVariantTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        code = """
const {render}=require('./policy-tools.cjs');
const v12=require('./v12-profile.cjs');
const inputs={v11:{executionGuard:{enabled:true}},
 v12:{...v12,executionGuard:{enabled:true}},
 v13:{...v12,maxDelete:1,executionGuard:{enabled:true},reclaimPlanning:{enabled:true},
      sharedGroupReclaim:{enabled:true},recoveryGroupFallback:{enabled:true}},
 v14:{...v12,maxDelete:1,executionGuard:{enabled:true},precriticalReclaim:{enabled:true},
      reclaimPlanning:{enabled:true},sharedGroupReclaim:{enabled:true},
      recoveryGroupFallback:{enabled:true,allowInsufficientDirect:true}},hdd:{diskType:'HDD'}};
console.log(JSON.stringify(Object.fromEntries(Object.entries(inputs).map(([k,v])=>[k,render(v)]))));
"""
        cls.policies = json.loads(subprocess.check_output(['node', '-e', code], cwd=ROOT, text=True))

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'input.jsonl'

    def write_input(self, names, variants):
        ts = 1800000000
        policies = {n: {'code': self.policies[n]['code'], 'profile': self.policies[n]['config'],
                        'build': self.policies[n]['build'], 'scheduling': {}} for n in names}
        header = {'type': 'header', 'from': ts, 'to': ts + len(names)*20, 'variants': variants,
                  'aliases': {'test': 'synthetic'}, 'fallbackCrons': {'test': '*/20 * * * * *'}, 'policies': policies}
        torrent = {'name': 'synthetic', 'category': 'FREE', 'tracker': 'example.invalid', 'state': 'uploading',
                   'size': 2**30, 'total_size': 2**30, 'completed': 2**30, 'progress': 1, 'uploaded': 0,
                   'downloaded': 2**30, 'upspeed': 0, 'dlspeed': 0, 'added_on': ts-86400, 'completion_on': ts-3600}
        lines = [header]
        for i, name in enumerate(names):
            lines.append({'clientId': 'test', 'pollId': i+1, 'ts': ts+i*20, 'policyId': name, 'full': True,
                          'frame': {'torrents': {'a'*40: torrent}, 'removed': [], 'server': {
                              'free_space_on_disk': 1000*2**30, 'up_info_speed': 0, 'dl_info_speed': 0,
                              'queued_io_jobs': 0, 'read_cache_overload': 0, 'write_cache_overload': 0}}})
        self.path.write_text(''.join(json.dumps(x)+'\n' for x in lines))

    def run_variant(self, variant):
        return run_worker(self.path, variant, time.monotonic()+10)['clients'][0]

    def test_defaults_pass_real_v11_v12_hdd_and_mixed_builds(self):
        before = copy.deepcopy(self.policies)
        compatible = DEFAULT_VARIANTS + ['normal120', 'normal_finish15']
        for names in (['v11'], ['v12'], ['v13'], ['v14'], ['hdd'], ['v11', 'v12'], ['v13', 'v14']):
            self.write_input(names, compatible)
            original = self.path.read_bytes()
            for variant in compatible:
                with self.subTest(names=names, variant=variant):
                    client = self.run_variant(variant)
                    self.assertEqual(client['evaluations'], len(names))
                    self.assertEqual(len(client['variantProfiles']), len(names))
                    for p in client['variantProfiles']:
                        self.assertEqual(p['variant'], variant)
                        if variant == 'baseline':
                            self.assertEqual(p['changes'], {})
                            self.assertTrue(p['noEffect'])
            self.assertEqual(self.path.read_bytes(), original)
        self.assertEqual(self.policies, before)

    def test_paired_names_disclose_every_actual_changed_threshold(self):
        self.write_input(['v12'], DEFAULT_VARIANTS)
        changes = self.run_variant('fast90_normal90')['variantProfiles'][0]['changes']
        self.assertEqual(changes, {'blackCar.fastSustainedSeconds': {'before': 40, 'after': 90},
                                   'blackCar.sustainedSeconds': {'before': 60, 'after': 90}})
        changes = self.run_variant('normal150_unknown180')['variantProfiles'][0]['changes']
        self.assertEqual(changes, {'blackCar.sustainedSeconds': {'before': 60, 'after': 150},
                                   'blackCar.unknownSustainedSeconds': {'before': 120, 'after': 180}})

    def test_legacy_single_parameter_variants_fail_clearly_on_v12(self):
        for variant in ('fast90', 'normal150'):
            self.write_input(['v12'], [variant])
            with self.subTest(variant=variant), self.assertRaisesRegex(RuntimeError, 'require fast <= normal <= unknown'):
                self.run_variant(variant)

    def test_legacy_variants_keep_original_semantics_on_v11(self):
        for variant in ('fast90', 'normal150'):
            self.write_input(['v11'], [variant])
            self.assertEqual(len(self.run_variant(variant)['variantProfiles'][0]['changes']), 1)

    def test_v12_ablations_change_only_named_features(self):
        expected = {'recent_evidence_off': ['lowReturnEvidence.enabled'],
                    'recovery_large_off': ['recoveryLargeReclaim.enabled'],
                    'confirmation_v11': ['blackCar.fastSustainedSeconds', 'blackCar.sustainedSeconds',
                                         'blackCar.unknownSustainedSeconds', 'bandwidthCompetition.lowReturnSeconds',
                                         'highLoadLowReturn.sustainedSeconds']}
        for variant, keys in expected.items():
            self.write_input(['v12'], [variant])
            changes = self.run_variant(variant)['variantProfiles'][0]['changes']
            self.assertEqual(sorted(changes), sorted(keys))

    def test_v12_ablation_is_not_silently_noop_on_older_build(self):
        for variant in ('recent_evidence_off', 'recovery_large_off', 'confirmation_v11'):
            self.write_input(['v11', 'v12'], [variant])
            with self.subTest(variant=variant), self.assertRaisesRegex(RuntimeError, 'requires enabled'):
                self.run_variant(variant)

    def test_v13_group_ablations_are_explicit_and_do_not_silently_disable_dependencies(self):
        self.write_input(['v13'], ['recovery_group_off', 'recovery_large_group_off', 'recovery_large_off'])
        self.assertEqual(sorted(self.run_variant('recovery_group_off')['variantProfiles'][0]['changes']),
                         ['recoveryGroupFallback.enabled'])
        self.assertEqual(sorted(self.run_variant('recovery_large_group_off')['variantProfiles'][0]['changes']),
                         ['recoveryGroupFallback.enabled', 'recoveryLargeReclaim.enabled'])
        with self.assertRaisesRegex(RuntimeError, 'explicit recovery_large_group_off'):
            self.run_variant('recovery_large_off')
        self.write_input(['v12'], ['recovery_group_off'])
        with self.assertRaisesRegex(RuntimeError, 'requires enabled recoveryGroupFallback'):
            self.run_variant('recovery_group_off')

    def test_v14_ablation_changes_only_its_opt_in_and_rejects_older_profiles(self):
        self.write_input(['v14'], ['recovery_insufficient_off', 'recovery_group_off'])
        self.assertEqual(self.run_variant('recovery_insufficient_off')['variantProfiles'][0]['changes'],
                         {'recoveryGroupFallback.allowInsufficientDirect': {'before': True, 'after': False}})
        # Parent off is explicit and leaves the inert child setting untouched.
        self.assertEqual(sorted(self.run_variant('recovery_group_off')['variantProfiles'][0]['changes']),
                         ['recoveryGroupFallback.enabled'])
        for name in ('v12', 'v13'):
            self.write_input([name], ['recovery_insufficient_off'])
            with self.assertRaisesRegex(RuntimeError, 'requires enabled'):
                self.run_variant('recovery_insufficient_off')

    def test_requested_variants_are_supported_and_defaults_bounded(self):
        self.assertEqual(len(DEFAULT_VARIANTS), 4)
        self.assertTrue(set(DEFAULT_VARIANTS).issubset(VARIANTS))


if __name__ == '__main__':
    unittest.main()
