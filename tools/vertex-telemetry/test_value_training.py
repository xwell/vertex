import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest import mock
import zlib

from value_training import Recorder, GIB
from value_training_agent import FrameSource, RBXSource, BOOTSTRAP, ro

START = 86400
H = 'a'*40
J = 'b'*40
CFG = {'client_id':'deadbeef','policy_family':'test','hardware':{'upload_mbps':500,'download_mbps':1000}}


def torrent(up=0, **kw):
    return dict({'added_on':123,'uploaded':up,'downloaded':50,'state':'uploading','category':'FREE|private-name',
                 'tracker':'secret.example','name':'never-save-this','save_path':'/do/not/save','up_limit':10000,'dl_limit':0,
                 'bufferStorage':{'known':True,'sharedPeers':1}}, **kw)


class DatasetTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.r = Recorder(self.db, b'k'*32, 'test')
        self.p = self.r.register('test','v1',CFG['hardware'])
        self.first()

    def tearDown(self):
        self.db.close()

    def first(self):
        self.r.feed(START, True, {H:torrent()}, [], {'free_space_on_disk':90*GIB}, self.p)

    def tick(self, sec, up, **kw):
        self.r.feed(START+sec,False,{H:{'uploaded':up,**kw}},[],{},self.p)

    def row(self, sql, *args):
        return self.db.execute(sql,args).fetchone()

    def test_exact_observed_zero_and_positive_without_future_features(self):
        for n in range(1,71):
            self.tick(n*60, 0 if n<=60 else n-60)
        self.assertEqual(self.row('select label,future_upload_bytes,label_seconds from samples where id=1'), ('observed',0,3600))
        self.assertEqual(self.row('select target_upload_bytes,past_up_bytes_5m,nominal_upload_mbps from training_1h where feature_at=?', START+300), (5,0,500))
        self.assertEqual(self.row('select past_up_bytes_60m,past_seconds_60m from samples join frames on frames.id=frame_id where at=?',START+3600),(0,3600))
        self.assertIsNone(self.row('select past_up_bytes_5m from samples where id=1')[0])
        schema = {c[1] for c in self.db.execute('pragma table_info(training_1h)')}
        self.assertFalse(schema & {'future_download_bytes','label_seconds','label','future_upload_bytes'})
        self.assertIn('target_upload_bytes',schema)

    def test_real_endpoint_timing_and_missing_sentinel(self):
        for n in range(1,61): self.tick(n*60-.5,n, num_leechs=-1)
        self.tick(3661,100)
        self.assertEqual(self.row('select future_upload_bytes,label_seconds from samples where id=1'),(100,3661))
        self.assertIsNone(self.row('select num_leechs from samples order by id desc')[0])

    def test_disappearance_and_readd_not_same_segment(self):
        self.r.feed(START+10,False,{},[H],{},self.p)
        self.r.feed(START+20,False,{H:torrent(300)},[],{},self.p)
        self.assertEqual(list(self.db.execute('select label,segment_start,future_upload_bytes from samples order by id')),
                         [('disappeared',START,None),('pending',START+20,None)])
        self.assertEqual(self.row('select count(distinct content_key) from samples')[0],1)

    def test_counter_rollbacks_and_missing_are_not_zero(self):
        self.tick(30,500); self.tick(60,3); self.tick(70,None); self.tick(90,1)
        self.assertEqual(list(self.db.execute('select label,future_upload_bytes from samples order by id')),
                         [('reset',None),('missing-counter',None),('pending',None)])

    def test_changed_added_time_never_bridges(self):
        self.tick(20,20,added_on=124)
        self.assertEqual(self.row('select label from samples where id=1'),('reset',))

    def test_failed_or_incomplete_poll_never_means_disappearance(self):
        self.r.feed(START+10,True,{},[],{},self.p,expected=1000)
        self.assertEqual(self.row('select label from samples where id=1'),('incomplete-snapshot',))
        self.tick(60,10); self.assertFalse(self.r.ready)
        self.r.feed(START+120, True,{H:torrent(50)},[],{},self.p)
        self.r.break_all('source-failure'); self.assertFalse(self.r.ready)
        self.assertEqual(self.row('select count(*) from samples where future_upload_bytes is not null'),(0,))

    def test_idle_gap_rejects_delta_until_full(self):
        self.tick(200,5)
        self.assertEqual(self.row('select label from samples where id=1'),('gap',)); self.assertFalse(self.r.ready)

    def test_paused_and_limit_changes_between_grid_ticks_are_flagged(self):
        self.tick(10,2,state='stoppedUP'); self.tick(20,3,state='uploading')
        for n in range(1,66): self.tick(n*60,10*n,up_limit=7000 if n>=3 else 10000)
        self.assertEqual(self.row('select label,future_upload_bytes from samples where id=1'),('intervened',600))
        self.assertEqual(self.row('select label from samples where id=2'),('observed',)) # stable positive cap is a covariate

    def test_changed_profile_and_restart_censor_pending_only(self):
        p2=self.r.register('test','v2',CFG['hardware'])
        self.r.feed(START+60, False,{},[],{},p2)
        Recorder(self.db,b'k'*32,'test')
        self.assertEqual(list(self.db.execute('select label from samples order by id')), [('policy-change',),('restart',)])
        self.assertEqual(self.row('select sum(n) from quality'),(2,))

    def test_pools_first_seen_pressure_and_no_future_link(self):
        self.r.feed(START+30,False,{J:torrent(9)},[],{},self.p)
        self.r.feed(START+60,False,{},[],{'free_space_on_disk':45*GIB},self.p,pressure_below=60*GIB)
        self.assertEqual(self.row("select count(*) from samples join frames on frames.id=frame_id where cadence='pressure'"),(2,))
        self.r.decision('policy-returned','id1',START+62,H,'r','v',{'eventId':'event','sampleTime':START+50,
                        'candidate':{'reason':'space','storage':{'directReclaimBytes':0}}})
        self.assertEqual(self.row('select frames.at,pool_age_s,direct_est_bytes from decisions join frames on pool_frame=frames.id'),(START,50,0))
        self.r.decision('policy-returned','id2',START+1000,H,'r','v',{'sampleTime':START+1000})
        self.assertIsNone(self.row('select pool_frame from decisions where at=?',START+1000)[0])

    def test_partial_valid_population_not_claimed_as_full_pool(self):
        self.r.feed(START+60,True,{H:torrent(),J:torrent(uploaded=None)},[],{'free_space_on_disk':1},self.p,pressure_below=2)
        self.assertEqual(self.row('select full_pool,torrent_count from frames order by at desc limit 1'),(0,2))

    def test_privacy_and_trim(self):
        self.tick(60,3)
        dump='\n'.join(self.db.iterdump())
        for secret in (H,'private-name','never-save-this','secret.example','/do/not/save'):
            self.assertNotIn(secret,dump)
        self.assertEqual(self.row('select shared_peers,free_category from samples'),(1,1))
        self.r.trim(START+50*86400,42)
        for table in ['frames','samples','quality']:
            self.assertEqual(self.row('select count(*) from '+table),(0,))


class Adapters(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.path=Path(self.tmp.name)
        self.addCleanup(self.tmp.cleanup)
        self.db=sqlite3.connect(':memory:');self.addCleanup(self.db.close)
        self.rec=Recorder(self.db,b'k'*32,'node')

    def test_local_bootstrap_replays_only_after_floor_and_resumes_idempotently(self):
        path=self.path/'raw.sqlite'; d=sqlite3.connect(path)
        d.executescript('''create table polls(id integer primary key,client_id,ts,ok,torrent_count,policy_id);
          create table frames(poll_id integer primary key,full_snapshot,payload);create table policies(id,client_id,build,mode,rules,profile);
          create table events(kind,id,ts,hash,rule_id,build,payload,client_id);''')
        d.execute('insert into policies values(?,?,?,?,?,?)',('p','deadbeef','v','observe','[]','{"disk":{"recoverGiB":50}}'))
        for i in range(151):
            full=i%5==0;ts=START+i*60
            doc={'torrents':{H:torrent(i*600)} if full else {H:{'uploaded':i*600}},'server':{},'removed':[]}
            d.execute('insert into polls values(?,?,?,?,?,?)',(i,'deadbeef',ts,1,1,'p'))
            d.execute('insert into frames values(?,?,?)',(i,full,zlib.compress(json.dumps(doc).encode())))
        d.commit();d.close()
        now=START+150*60; src=FrameSource(path,CFG,self.rec,now)
        while src.step(now): pass
        self.assertGreater(self.db.execute('select min(at) from frames').fetchone()[0],now-BOOTSTRAP)
        self.assertEqual(self.db.execute('select distinct target_upload_bytes from training_1h').fetchall(), [(36000,)])
        n=self.db.execute('select count(*) from samples').fetchone()
        rec2=Recorder(self.db,b'k'*32,'node');src2=FrameSource(path,CFG,rec2,now+5)
        while src2.step(now+5):pass
        self.assertEqual(n,self.db.execute('select count(*) from samples').fetchone())
        with self.assertRaises(sqlite3.OperationalError):
            ro_db=ro(path)
            try: ro_db.execute('delete from polls')
            finally:ro_db.close()

    def test_direct_rid_cadence_metadata_no_secret_and_failures(self):
        (self.path/'client').mkdir();(self.path/'rule'/'delete').mkdir(parents=True)
        client={'id':'deadbeef','type':'qBittorrent','enable':True,'autoDelete':True,'clientUrl':'http://example.invalid','username':'user','password':'PRIVATE','deleteRules':['aabbccdd']}
        (self.path/'client'/'deadbeef.json').write_text(json.dumps(client));rule=self.path/'rule'/'delete'/'aabbccdd.json';rule.write_text('private-code')
        s=RBXSource(self.path,CFG,self.rec)
        s.qb.poll=mock.Mock(side_effect=[{'ok':True,'ts':START,'full':True,'torrents':{H:torrent()},'removed':[],'server':{}},
            {'ok':True,'ts':START+60,'full':False,'torrents':{H:{'uploaded':12}},'removed':[],'server':{}},
            {'ok':False,'ts':START+120}])
        for sec in (0,5,60,65):s.step(START+sec)
        self.assertEqual(s.qb.poll.call_count,2);self.assertEqual(self.rec.book[H]['added_on'],123)
        s.step(START+120)
        self.assertEqual(self.db.execute('select label from samples').fetchone(),('source-failure',))
        prev=s.local_policy();rule.write_text('different');self.assertNotEqual(prev,s.local_policy())
        dump='\n'.join(self.db.iterdump());self.assertNotIn('PRIVATE',dump);self.assertNotIn('private-code',dump)


if __name__=='__main__': unittest.main()
