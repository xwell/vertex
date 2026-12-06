import contextlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
from pathlib import Path
import socket
import sqlite3
import tempfile
import threading
import time
import unittest
import urllib.error
from unittest import mock

from rbx_request_diag import CID, DAY, DIR, LEDGER, PLAN, CountedBody, Trial, error_kind, report
from value_training import Recorder
from value_training_agent import RBXSource

SECRET='private-test-passkey-987654321'
HASH='a'*40


class Handler(BaseHTTPRequestHandler):
    def log_message(self,*_):pass

    def respond(self):
        path=self.path.split('/api/v2/')[-1]
        self.server.calls.append((self.command,path))
        mode=self.server.mode if path.startswith('sync/') else 'normal'
        def headers(code,n=None,cookie=False):
            self.send_response(code)
            if n is not None:self.send_header('Content-Length',str(n))
            if cookie:self.send_header('Set-Cookie','SID='+SECRET+'; Path=/')
            if mode=='redirect':self.send_header('Location','/not-allowed?'+SECRET)
            if mode=='chunked':self.send_header('Transfer-Encoding','chunked')
            self.end_headers()
        if path=='auth/login':
            self.server.assertion(self.command=='POST' and SECRET.encode() in self.rfile.read(int(self.headers['Content-Length'])))
            headers(200,4,True);self.wfile.write(b'Ok.\n');return
        if 'SID='+SECRET not in self.headers.get('Cookie',''):
            headers(403,0);return
        if path.startswith('app/'):
            headers(200,1);self.wfile.write(b'5');return
        if mode in ('redirect','forbidden'):
            headers(302 if mode=='redirect' else 403,0);return
        if mode=='headers-timeout':time.sleep(.45)
        full=path.endswith('rid=0');data={'rid':17 if full else 18,'server_state':{'free_space_on_disk':300000},
                'torrents':{HASH:({'name':SECRET,'save_path':'/private/'+SECRET,'added_on':123,'size':100,
                'uploaded':0,'downloaded':4,'state':'uploading','up_limit':0,'dl_limit':0} if full else {'uploaded':10})},
                'full_update':full}
        payload=b'{'+SECRET.encode() if mode=='bad-json' else json.dumps(data).encode()
        if mode=='chunked':
            headers(200)
            for b in (payload[:7],payload[7:]):self.wfile.write(f'{len(b):x}\r\n'.encode()+b+b'\r\n')
            self.wfile.write(b'0\r\n\r\n');return
        headers(200,len(payload))
        if mode=='body-timeout':
            self.wfile.write(payload[:13]);self.wfile.flush();time.sleep(.45);return
        self.wfile.write(payload)

    def do_GET(self):
        try:self.respond()
        except (BrokenPipeError,ConnectionResetError):pass
    do_POST=do_GET


class Diagnostics(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name);self.state=self.root/'RBX';self.di=self.state/DIR;self.di.mkdir(parents=True)
        self.start=int(time.time()//60)*60
        (self.di/PLAN).write_text(json.dumps({'host':'RBX','client_id':CID,'start':self.start,'end':self.start+DAY}))
        self.tr=Trial.load(self.state,'RBX',CID);self.assertIsNotNone(self.tr)
        self.server=ThreadingHTTPServer(('127.0.0.1',0),Handler);self.server.mode='normal';self.server.calls=[];self.server.assertion=self.assertTrue
        th=threading.Thread(target=self.server.serve_forever,kwargs={'poll_interval':.02},daemon=True);th.start()
        self.addCleanup(th.join);self.addCleanup(self.server.server_close);self.addCleanup(self.server.shutdown)
        for folder in ('client','rule/delete'):(self.root/folder).mkdir(parents=True)
        self.cfg={'client_id':CID,'hardware':{},'policy_family':'test'}
        (self.root/'client'/f'{CID}.json').write_text(json.dumps({'id':CID,'type':'qBittorrent','enable':True,
            'username':SECRET,'password':SECRET,'clientUrl':'http://127.0.0.1:'+str(self.server.server_port),'deleteRules':[]}))
        self.db=sqlite3.connect(':memory:');self.addCleanup(self.db.close);self.rec=Recorder(self.db,b'q'*32,'RBX')
        self.src=RBXSource(self.root,self.cfg,self.rec,self.tr);self.src.qb.timeout=.12

    def step(self,minute,mode='normal',commit=True):
        now=self.start+minute*60+1;self.server.mode=mode
        # Control QB wall-time/retry deadlines, not socket timing or monotonic stage durations.
        with mock.patch('collector.time.time',return_value=now+1):
            with self.db:self.src.step(now)
        if commit:self.tr.after_commit(now+2)

    def rows(self):
        return [json.loads(l) for l in (self.di/LEDGER).read_text().splitlines()]

    def test_natural_calls_no_duplicate_login_cookie_or_mutation(self):
        self.server.mode='chunked';self.step(0,'chunked',commit=False)
        self.assertFalse((self.di/LEDGER).exists());self.tr.after_commit(self.start+2)
        self.step(0);self.step(1,'chunked')
        self.assertEqual(self.rec.book[HASH]['uploaded'],10);self.assertEqual(self.rec.book[HASH]['name'],SECRET)
        self.step(1440)  # The original 90s gap guard still discards a delta after a day of silence.
        r=self.rows();self.assertEqual(len(r),2);self.assertEqual(r[1]['outcome'],'accepted');self.assertFalse(r[1]['full_update'])
        self.assertEqual([s['operation'] for s in r[0]['requests']],['login','version','webapi-version','sync-full'])
        self.assertEqual([s['operation'] for s in r[1]['requests']],['sync-delta'])
        self.assertEqual(self.server.calls,[('POST','auth/login'),('GET','app/version'),('GET','app/webapiVersion'),
                                         ('GET','sync/maindata?rid=0'),('GET','sync/maindata?rid=17'),('GET','sync/maindata?rid=18')])
        self.assertFalse(self.rec.ready);self.assertEqual(self.src.qb.rid,0)
        final=json.loads((self.di/'final.json').read_bytes());self.assertEqual(final['attempts'],2);self.assertEqual(final['state'],'elapsed')
        self.assertTrue(Trial(self.di).finalized)
        with self.assertRaisesRegex(ValueError,'not allowed'):self.src.qb.request('torrents/delete',b'x')
        for secret in (HASH,SECRET,'127.0.0.1','/api/v2','cookie','rid='):
            self.assertNotIn(secret,(self.di/LEDGER).read_text().lower())

    def test_partial_200_body_timeout_actual_rowcount_and_full_recovery(self):
        self.step(0);self.step(1,'body-timeout');self.step(2,'body-timeout');self.step(3)
        ok,fail,consecutive,recovery=self.rows();self.assertEqual(fail['source_failure_labels'],1)
        self.assertEqual(consecutive['source_failure_labels'],0)
        self.assertEqual(self.db.execute("SELECT count(*) FROM samples WHERE label='source-failure'").fetchone()[0],1)
        self.assertEqual(fail['failed_phase'],'body');self.assertEqual(fail['error'],'timeout')
        stage=fail['requests'][-1];self.assertEqual((stage['operation'],stage['status'],stage['body_bytes']),('sync-delta',200,13))
        self.assertGreater(stage['elapsed_ms'],stage['headers_ms']);self.assertIsNotNone(stage['connect_ms'])
        self.assertEqual((recovery['requested'],recovery['full_update'],recovery['previous_ok_at']),('full',True,ok['ended_at']))
        report_=report(self.di,self.start+240);self.assertEqual(report_['verified_full_recoveries'],1)
        self.assertEqual(report_['failed_attempts_in_recovered_episodes'],2);self.assertEqual(report_['partial_http200_body_failures'],2)
        self.assertEqual(report_['unmatched_failed_attempts'],0);self.assertEqual(report_['recoveries_within_90s'],0)

    def test_headers_vs_http_vs_validation_and_no_follow_redirect(self):
        self.step(0);self.step(1,'headers-timeout');self.step(2,'redirect');self.step(3,'bad-json');self.step(4,'forbidden')
        _,headers,red,bad,forbid=self.rows();s=headers['requests'][-1]
        self.assertEqual((headers['error'],headers['failed_phase'],s['status'],s['body_bytes']),('timeout','wait-headers',None,0))
        self.assertEqual((red['error'],red['requests'][-1]['status']),('http-status',302));self.assertEqual(forbid['requests'][-1]['status'],403)
        self.assertEqual((bad['error'],bad['failed_phase'],bad['requests'][-1]['status']),('invalid-json','validate',200))
        self.assertFalse(any('not-allowed' in path for _,path in self.server.calls));self.assertNotIn(SECRET,(self.di/LEDGER).read_text())

    def test_connect_failure_dns_categories_do_not_leak_exception_strings(self):
        with mock.patch('http.client.HTTPConnection.connect',side_effect=ConnectionRefusedError(SECRET)):
            self.step(0)
        f=self.rows()[0];self.assertEqual((f['failed_phase'],f['error'],f['requests'][-1]['operation']),('connect','refused','login'))
        self.assertEqual(error_kind(urllib.error.URLError(socket.gaierror(SECRET))),'dns')
        self.assertEqual(error_kind(urllib.error.URLError(SECRET)),'other-transport');self.assertNotIn(SECRET,str(f))

    def test_real_http_results_match_uninstrumented_reference(self):
        plain=RBXSource(self.root,self.cfg,self.rec); plain.qb.timeout=.12
        for i,mode in enumerate(('normal','chunked','bad-json','headers-timeout','body-timeout','forbidden','normal')):
            with self.subTest(mode=mode):
                self.server.mode=mode;plain.local_policy();self.src.local_policy()
                self.tr.begin(self.start+60*i,None,self.src.qb.rid)
                baseline=plain.qb.poll();measured=self.src.qb.poll();self.tr.finish(measured,measured['ok'],0)
                self.assertEqual({k:v for k,v in baseline.items() if k not in ('ts','ms')},
                                 {k:v for k,v in measured.items() if k not in ('ts','ms')})
                self.assertEqual(plain.qb.rid,self.src.qb.rid);self.assertEqual(plain.qb.failures,self.src.qb.failures)
                self.assertEqual(plain.qb.authenticated,self.src.qb.authenticated)

    def test_bounded_body_ignores_bytes_beyond_original_sentinel(self):
        d={};body=CountedBody(mock.Mock(status=200,read1=io.BytesIO(b'abcdefg').read1),d,time.monotonic())
        self.assertEqual(body.read(4),b'abcd');self.assertEqual(d['body_bytes'],4)

    def test_stop_expiry_and_missing_or_wrong_plan_do_not_change_source(self):
        self.assertFalse(self.tr.admits(self.start-1));self.assertTrue(self.tr.admits(self.start));self.assertFalse(self.tr.admits(self.start+DAY))
        self.assertIsNone(Trial.load(self.state,'BHS',CID));self.assertIsNone(Trial.load(self.state,'RBX','wrong'))
        (self.di/'STOP').touch();self.step(0);self.assertFalse((self.di/LEDGER).exists());self.assertTrue(self.rec.ready)
        plan=self.di/PLAN;plan.write_text(json.dumps({'host':'RBX','client_id':CID,'start':self.start,'end':self.start+2*DAY}))
        with contextlib.redirect_stderr(io.StringIO()):self.assertIsNone(Trial.load(self.state,'RBX',CID))
        plan.unlink();self.assertIsNone(Trial.load(self.state,'RBX',CID))

    def test_append_fails_without_rolling_back_observations(self):
        (self.di/LEDGER).mkdir()
        with contextlib.redirect_stderr(io.StringIO()):self.step(0);self.step(1)
        self.assertEqual(self.tr.write_errors,2);self.assertTrue(self.rec.ready)
        self.assertEqual(self.rec.book[HASH]['uploaded'],10)

    def test_missing_commit_record_is_not_a_verified_failure_recovery(self):
        self.step(0);self.step(1,'body-timeout');self.step(2,'forbidden');self.step(3)
        ledger=self.di/LEDGER;lines=ledger.read_bytes().splitlines(keepends=True);ledger.write_bytes(b''.join(lines[:2]+lines[3:]))
        r=report(self.di,self.start+180);self.assertEqual(r['missing_attempts_by_sequence'],1)
        self.assertEqual((r['verified_full_recoveries'],r['unmatched_failed_attempts']),(0,1))

    def test_do_not_stitch_across_restart_and_report_incomplete_tail(self):
        self.step(0);self.step(1,'body-timeout');self.tr.pid+=1;self.step(2);self.step(3,'forbidden')
        with (self.di/LEDGER).open('ab') as f:f.write(b'{"broken":')
        r=report(self.di,self.start+180);self.assertEqual((r['verified_full_recoveries'],r['unmatched_failed_attempts'],r['open_failed_attempts_at_tail']),(0,2,1))
        self.assertEqual(r['invalid_ledger_lines'],1)


if __name__=='__main__':unittest.main()
