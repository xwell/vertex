"""Split metadata/payload JSON preserves policy inputs without unsafe raw JSON splicing."""
import json
from pathlib import Path
import subprocess
import unittest
from replay import DEFAULT_VARIANTS
import test_replay_variants as fixtures

class ReplayFramingTests(unittest.TestCase):
    setUp=fixtures.ReplayVariantTests.setUp
    write_input=fixtures.ReplayVariantTests.write_input
    @classmethod
    def setUpClass(cls):
        fixtures.ReplayVariantTests.setUpClass();cls.policies=fixtures.ReplayVariantTests.policies
    def worker(self,variant='baseline',ok=True):
        p=subprocess.run(['node','--jitless','--max-old-space-size=128','--max-semi-space-size=16',str(Path(__file__).with_name('replay.cjs')),'--variant',variant],input=self.path.read_bytes(),capture_output=True,timeout=15)
        if ok:
            self.assertEqual(p.returncode,0,p.stderr.decode());return json.loads(p.stdout)
        self.assertNotEqual(p.returncode,0);return p.stderr.decode()
    def split(self,lines):
        out=[json.dumps({**lines[0],'frameEncoding':'split-json-v1'},ensure_ascii=False)]
        for item in lines[1:]:
            meta={k:v for k,v in item.items() if k!='frame'}
            out.extend([json.dumps({'type':'frame-meta',**meta},ensure_ascii=False),json.dumps(item['frame'],ensure_ascii=False)])
        return '\n'.join(out)+'\n'
    def test_split_is_identical_for_all_variants_and_mixed_builds_with_unicode(self):
        for names in (['v12'],['v14'],['hdd'],['v13','v14']):
            self.write_input(names,DEFAULT_VARIANTS);lines=[json.loads(l) for l in self.path.read_text().splitlines()]
            for item in lines[1:]:
                for t in item['frame']['torrents'].values():t['name']='中文种名\n带换行和"引号"'
            inline=''.join(json.dumps(l,ensure_ascii=False)+'\n' for l in lines)
            for variant in DEFAULT_VARIANTS:
                self.path.write_text(inline);old=self.worker(variant)
                self.path.write_text(self.split(lines));new=self.worker(variant)
                self.assertEqual(old['clients'],new['clients'])
                self.assertEqual(old['workerMetrics']['frames'],new['workerMetrics']['frames'])
                self.assertEqual(new['workerMetrics']['frameEncoding'],'split-json-v1')
    def test_incomplete_payload_is_failure_not_partial_success(self):
        self.write_input(['v14'],['baseline']);lines=[json.loads(l) for l in self.path.read_text().splitlines()]
        s=self.split(lines).splitlines();self.path.write_text('\n'.join(s[:-1])+'\n')
        self.assertIn('incomplete frame payload',self.worker(ok=False))
    def test_payload_cannot_inject_outer_metadata_or_a_new_header(self):
        self.write_input(['v14'],['baseline']);lines=[json.loads(l) for l in self.path.read_text().splitlines()]
        s=self.split(lines).splitlines();s[-1]='{}, "clientId":"different"';self.path.write_text('\n'.join(s)+'\n');self.worker(ok=False)
        lines[-1]['frame']['type']='header';self.path.write_text(self.split(lines));good=self.worker()
        self.assertEqual(good['clients'][0]['clientId'],'test')
    def test_unknown_encoding_or_missing_metadata_fails_closed(self):
        self.write_input(['v14'],['baseline']);lines=[json.loads(l) for l in self.path.read_text().splitlines()]
        lines[0]['frameEncoding']='unknown';self.path.write_text(''.join(json.dumps(l)+'\n' for l in lines));self.assertIn('unknown frame encoding',self.worker(ok=False))
        lines[0]['frameEncoding']='split-json-v1';self.path.write_text(''.join(json.dumps(l)+'\n' for l in lines));self.assertIn('expected frame metadata',self.worker(ok=False))

if __name__=='__main__':unittest.main()
