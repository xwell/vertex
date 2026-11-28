"""Same-realm bindings must preserve candidates, variants and unknown-code fallback."""
import json
from pathlib import Path
import subprocess
import unittest

from replay import DEFAULT_VARIANTS
import test_replay_variants as fixtures


class ReplayIntrinsicTests(unittest.TestCase):
    setUp = fixtures.ReplayVariantTests.setUp
    write_input = fixtures.ReplayVariantTests.write_input

    @classmethod
    def setUpClass(cls):
        fixtures.ReplayVariantTests.setUpClass()
        cls.policies = fixtures.ReplayVariantTests.policies

    def worker(self, variant, *flags):
        return json.loads(subprocess.check_output([
            '/usr/bin/node', '--jitless', '--max-old-space-size=128', '--max-semi-space-size=16',
            str(Path(__file__).with_name('replay.cjs')), '--variant', variant, *flags],
            input=self.path.read_bytes(), stderr=subprocess.PIPE, timeout=15))

    def test_same_realm_bindings_match_global_and_full_call_reference(self):
        for names in (['v11'], ['v12'], ['v13'], ['v14'], ['hdd'], ['v11', 'v12'], ['v13', 'v14']):
            self.write_input(names, DEFAULT_VARIANTS)
            # Multiple tasks exercise complete batch versus per-torrent cached calls.
            lines=[json.loads(line) for line in self.path.read_text().splitlines()]
            for frame in lines[1:]:
                original=next(iter(frame['frame']['torrents'].values()))
                frame['frame']['torrents']['b'*40]={**original,'name':'second'}
                frame['frame']['server']['free_space_on_disk']=45*2**30
            self.path.write_text(''.join(json.dumps(line)+'\n' for line in lines))
            before=self.path.read_bytes()
            for variant in DEFAULT_VARIANTS:
                with self.subTest(names=names,variant=variant):
                    optimized=self.worker(variant)
                    reference=self.worker(variant,'--reference-global-lookups')
                    full=self.worker(variant,'--reference-global-lookups','--reference-all-calls')
                    self.assertEqual(optimized['clients'],reference['clients'])
                    for client in full['clients']:
                        client['evaluationMode']='batch-observe-first-call'
                    self.assertEqual(optimized['clients'],full['clients'])
                    self.assertEqual(optimized['workerMetrics']['sameRealmIntrinsicContexts'],1)
                    self.assertEqual(reference['workerMetrics']['sameRealmIntrinsicContexts'],0)
            self.assertEqual(self.path.read_bytes(),before)

    def test_unknown_layout_retains_global_lookup_and_full_call_fallback(self):
        self.write_input(['v12'],['baseline'])
        lines=[json.loads(line) for line in self.path.read_text().splitlines()]
        p=lines[0]['policies']['v12']
        p['code']="(function(){const config = {};\n    // CONFIG_END\nreturn function(md,t){};})()"
        p['profile']={}
        self.path.write_text(''.join(json.dumps(line)+'\n' for line in lines))
        optimized=self.worker('baseline')
        self.assertEqual(optimized['workerMetrics']['sameRealmIntrinsicContexts'],0)
        self.assertEqual(optimized['clients'][0]['evaluationMode'],'reference-all-calls')

    def test_duplicate_reference_flag_is_rejected(self):
        self.write_input(['v12'],['baseline'])
        with self.assertRaises(subprocess.CalledProcessError):
            self.worker('baseline','--reference-global-lookups','--reference-global-lookups')


if __name__=='__main__':
    unittest.main()
