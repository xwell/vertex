import collections
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
import zlib

from value_training import GIB, pseudonym
from value_training_agent import ro
from value_training_shadow import (Anchor, CID, EvidenceError, FIELDS, HOUR, SCHEMA, SERVER,
                                   Timeline, VERSION, advance, evaluate, publish, summary)
from value_training_status import inspect_shadow

T=100*86400; RAW='a'*40; SECRET=b'Q'*32; KEY=pseudonym(SECRET,RAW)
VAL=(7,100,300,'uploading',100000,0,99999)
A=Anchor(99,T,KEY,7,100,300,'uploading',100000,0,'profile','policy',50*GIB)


def payload(data=None,removed=(),server=None):
    sv=dict(zip(SERVER,(0,0,5000000,1000)));sv.update(server or {})
    return zlib.compress(json.dumps({'torrents':data or {},'removed':list(removed),'server':sv}).encode())


def series(mutations=None):
    for s in range(0,3601,30):
        if s==300:
            r=[T+s,0,0,None,None,0,None]
        else:
            full=s in (0,330); patch={RAW:dict(zip(FIELDS,VAL))} if full else {}
            if s==3600:patch={RAW:{'uploaded':450,'downloaded':490}}
            r=[T+s,1,int(full),'policy',1,int(full),payload(patch)]
        yield mutations(s,r) if mutations else r


def repeat_test(mutations=None,window=(T,T+3600),runs=None,actions=None):
    wanted=collections.defaultdict(set)
    for t in window:wanted[t].add(KEY)
    tl=Timeline(wanted,SECRET)
    for row in series(mutations):tl.feed(*row)
    return tl.classify(A,window[1],{KEY:[(111,7,T,T+3720,None)]} if runs is None else runs,actions or {})


class Evidence(unittest.TestCase):
    def test_one_recovered_actual_delta_or_actual_zero(self):
        reason,row=repeat_test();self.assertEqual(reason,'single-short');self.assertEqual(row[-3:],(350,190,1))
        self.assertEqual(row[6:8],(T+270,T+330))
        def zero(s,r):
            if s==3600:r[-1]=payload()
            return r
        self.assertEqual(repeat_test(zero)[1][-3:],(0,0,1))

    def test_no_gap_two_gaps_and_two_consecutive_failures(self):
        def none(s,r):return [T+s,1,0,'policy',1,0,payload()] if s==300 else r
        self.assertEqual(repeat_test(none)[0],'not-one-gap')
        def multiple(s,r):
            if s in (600,270):return [T+s,0,0,None,None,0,None]
            return r
        for second,expected in [(270,'host-gap-or-policy-change'),(600,'not-one-gap')]:
            self.assertEqual(repeat_test(lambda s,r:multiple(s,r) if s==second else r)[0],expected)

    def test_post_failure_requires_native_full_and_checkpoint(self):
        def synthetic(s,r):
            if s==330:r[2]=0
            return r
        self.assertEqual(repeat_test(synthetic)[0],'host-gap-or-policy-change')
        def broken(s,r):
            if s==330:r[5]=0
            return r
        with self.assertRaises(EvidenceError):repeat_test(broken)

    def test_detects_temporary_per_task_changes_on_intermediate_poll(self):
        for k,v in [('up_limit',200),('dl_limit',None),('state','stoppedUP'),('uploaded',0),('downloaded',None),('size',0),('added_on',123)]:
            with self.subTest(k=k):
                def mutate(s,r):
                    if s in (120,150):r[-1]=payload({RAW:{k:v if s==120 else VAL[FIELDS.index(k)]}})
                    return r
                self.assertIsNone(repeat_test(mutate)[1])

    def test_stale_gaps_policy_global_counter_or_limit_change(self):
        for k,v in [('up_rate_limit',88),('dl_rate_limit',None),('alltime_ul',2),('alltime_dl',None)]:
            with self.subTest(k=k):
                def mutate(s,r):
                    if s==600:r[-1]=payload(server={k:v})
                    return r
                self.assertIsNone(repeat_test(mutate)[1])
        def policy(s,r):
            if s==240:r[3]='different'
            return r
        self.assertIsNone(repeat_test(policy)[1])
        tl=Timeline({T:{KEY},T+3600:{KEY}},SECRET)
        for row in series():
            if row[0]-T not in (600,630,660):tl.feed(*row)
        self.assertIsNone(tl.classify(A,T+3600,{KEY:[(1,7,T,T+3600,None)]},{})[1])

    def test_remove_readd_or_ambiguous_run_never_export(self):
        def remove(s,r):
            if s==600:r[4]=0;r[-1]=payload(removed=[RAW])
            if s==630:r[-1]=payload({RAW:dict(zip(FIELDS,VAL))})
            return r
        self.assertIsNone(repeat_test(remove)[1]);self.assertIsNone(repeat_test(runs={})[1])
        same=(1,7,T,T+3600,None)
        self.assertIsNone(repeat_test(runs={KEY:[same,same]})[1]);self.assertIsNone(repeat_test(runs={KEY:[(1,7,T,T+3600,T+3600)]})[1])

    def test_action_boundary_unresolved_and_other_torrent(self):
        for k in (KEY,None):self.assertIsNone(repeat_test(actions={k:[T+3600]})[1])
        self.assertIsNotNone(repeat_test(actions={KEY:[T], 'other':[T+100]})[1])


class Worker(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup);self.root=Path(self.tmp.name)
        bhs=self.root/'BHS';bhs.mkdir();self.strict=bhs/'training.sqlite';self.raw=self.root/'raw.sqlite'
        self.cfg={'state_dir':str(self.root),'hosts':{'BHS':{'client_id':CID,'source':'telemetry'}},
                  'raw_db':str(self.raw),'retention_days':42,'reserve_gib':0}
        (self.root/'content.key').write_bytes(SECRET)
        d=sqlite3.connect(self.strict);d.executescript('''create table meta(k,v);create table profiles(id,host,source,policy,metadata);
          create table frames(id integer primary key,at,cadence,free_space_on_disk,profile_id);
          create table samples(id integer primary key,frame_id,content_key,added_on,uploaded,downloaded,state,up_limit,dl_limit,
                               label,future_upload_bytes,future_download_bytes,label_seconds);''')
        d.execute('insert into profiles values(?,?,?,?,?)',('profile','BHS','local-telemetry','policy',json.dumps({'client_id':CID})))
        for k in ('last_ok','cursor'):d.execute('insert into meta values(?,?)',(k,T+8100))
        for i,s in enumerate((0,60,3600,3660)):
            d.execute('insert into frames values(?,?,?,?,?)',(i+1,T+s,'grid',50*GIB if s==0 else 60*GIB,'profile'))
        for i,j,l in [(1,1,'source-failure'),(2,1,'observed'),(3,2,'observed'),(4,1,'intervened')]:
            d.execute('insert into samples values(?,?,?,?,?,?,?,?,?,?,?,?,?)',(i,j,KEY,*VAL[:6],l,None,None,None))
        d.commit();d.close()
        d=sqlite3.connect(self.raw); d.executescript('''create table polls(id integer primary key,client_id,ts,ok,full_update,policy_id,torrent_count);
          create table frames(poll_id integer primary key,full_snapshot,payload);create table runs(hash,id,added_on,first_seen,last_seen,ended_at,client_id);
          create table events(ts,hash,client_id,kind);''')
        for i,(at,ok,full,pid,n,cp,buf) in enumerate(series()):
            d.execute('insert into polls values(?,?,?,?,?,?,?)',(i,CID,at,ok,full,pid,n))
            if buf:d.execute('insert into frames values(?,?,?)',(i,cp,buf))
        d.execute('insert into polls values(9999,?,?,?,?,?,?)',(CID,T+8100,1,0,'policy',1))
        d.execute('insert into runs values(?,?,?,?,?,?,?)',(RAW,11,7,T,T+8100,None,CID));d.commit();d.close()
        self.out=sqlite3.connect(':memory:');self.addCleanup(self.out.close);self.out.executescript(SCHEMA)

    def evaluate(self):return evaluate(self.strict,self.raw,SECRET,T,T+HOUR)
    def test_same_cohort_quality_idempotence_revoke_and_no_input_writes(self):
        hashes=[p.read_bytes() for p in (self.strict,self.raw)]
        for _ in range(2):publish(self.out,T,*self.evaluate())
        self.assertEqual(hashes,[p.read_bytes() for p in (self.strict,self.raw)])
        self.assertEqual(self.out.execute('select sample_id, shadow_upload_bytes,shadow_download_bytes from single_short').fetchall(),[(1,350,190)])
        c=summary(self.out);self.assertEqual(c['all_covered'],{'mature':4,'strict_observed':2,'extra_single_short':1,'strict_fraction':.5,'strict_plus_shadow_fraction':.75})
        self.assertEqual(c['free_below_60gib']['mature'],3);self.assertEqual(c['free_below_60gib']['strict_observed'],1)
        d=sqlite3.connect(self.raw);d.execute('insert into events values(?,?,?,?)',(T+210,None,CID,'action-failure'));d.commit();d.close()
        publish(self.out,T,*self.evaluate());self.assertEqual(self.out.execute('select count(*) from single_short').fetchone()[0],0)
        self.assertNotIn(RAW,'\n'.join(self.out.iterdump()))

    def test_timed_schedule_and_fingerprint_guard(self):
        s=advance(self.cfg,self.root,self.out,T+8100)
        self.assertEqual((s['new_hours'],s['condition'],s['processed_feature_until_exclusive']),(1,'ok',T+HOUR))
        self.assertEqual(advance(self.cfg,self.root,self.out,T+8100)['new_hours'],0)
        (self.root/'content.key').write_bytes(b'X'*32)
        with self.assertRaisesRegex(EvidenceError,'changed-bhs-database-or-key'):advance(self.cfg,self.root,self.out,T+8100)

    def test_no_early_mutation_on_pending_invalid_or_missing_frame(self):
        publish(self.out,T,*self.evaluate())
        for bad,sql in [('missing-successful-frame','delete from frames where poll_id=15'),('inventory-count-mismatch','update polls set torrent_count=77 where id=17')]:
            d=sqlite3.connect(self.raw);backup=list(d.iterdump());d.execute(sql);d.commit();d.close()
            with self.assertRaisesRegex(EvidenceError,bad):self.evaluate()
            self.assertEqual(self.out.execute('select count(*) from single_short').fetchone()[0],1)
            self.raw.unlink();d=sqlite3.connect(self.raw);d.executescript('\n'.join(backup));d.close()
        d=sqlite3.connect(self.strict);d.execute("update samples set label='pending' where id=2");d.commit();d.close()
        with self.assertRaisesRegex(EvidenceError,'pending-in-mature-bucket'):self.evaluate()

    def test_missing_timely_endpoint_expired_input_preserves_accepted(self):
        prev=self.evaluate();publish(self.out,T,*prev)
        with sqlite3.connect(self.strict) as d:d.execute('update frames set at=at+180 where at>=?',(T+3600,))
        self.assertEqual(self.evaluate()[3],{'no-timely-endpoint':1})
        with sqlite3.connect(self.strict) as d:d.execute('update frames set at=at-180 where at>=?',(T+3780,))
        with sqlite3.connect(self.raw) as d:d.execute('delete from frames where poll_id=0')
        res=self.evaluate();self.assertEqual(res[1],'expired-input');publish(self.out,T,*res)
        self.assertEqual(summary(self.out)['all_covered']['extra_single_short'],1)

    def test_disk_reserve_and_separate_stale_status(self):
        self.cfg['reserve_gib']=10**12
        with self.assertRaisesRegex(EvidenceError,'storage-hold'):advance(self.cfg,self.root,self.out,T+8100)
        self.assertEqual(inspect_shadow(self.cfg,T)['condition'],'unavailable')
        s=self.root/'BHS-single-gap';s.mkdir(); data={'condition':'ok','as_of':T,'version':VERSION,'processed_feature_until_exclusive':T-HOUR}
        (s/'latest.json').write_text(json.dumps(data))
        self.assertTrue(inspect_shadow(self.cfg,T)['fresh']);self.assertFalse(inspect_shadow(self.cfg,T+2*HOUR)['fresh'])


if __name__=='__main__':unittest.main()
