"""Outcome lookup memoization must preserve censoring, lifecycle and per-variant isolation."""
import copy
import sqlite3
import time
import unittest
from unittest.mock import patch
from replay import annotate_outcomes

class OutcomeCacheTests(unittest.TestCase):
    def setUp(self):
        self.db=sqlite3.connect(':memory:');self.db.row_factory=sqlite3.Row;self.addCleanup(self.db.close)
        self.db.executescript('''CREATE TABLE runs(id INTEGER,client_id TEXT,hash TEXT,added_on REAL,first_seen REAL,last_seen REAL,ended_at REAL,end_reason TEXT);
          CREATE TABLE samples(run_id INTEGER,ts REAL,up REAL,down REAL);''')
        self.db.execute('INSERT INTO runs VALUES(1,"a","h",10,900,5000,NULL,NULL)')
        self.db.executemany('INSERT INTO samples VALUES(?,?,?,?)',[(1,t,t*10,t*20) for t in range(1000,5020,60)])

    def candidate(self,at=1000,hash='h',added=10):
        return {'hash':hash,'addedTime':added,'firstCandidateAt':at,'reason':'space-low'}

    def result(self,items=None):
        return {'clients':[{'clientId':'a','variant':v,'firstCandidates':copy.deepcopy(items or [self.candidate()])}
                           for v in ['baseline','x','y','z']]}

    def run_both(self,result,end=5000):
        a=copy.deepcopy(result);b=copy.deepcopy(result);queries=[];self.db.set_trace_callback(queries.append)
        annotate_outcomes(self.db,a,end,use_cache=False);old=len(queries);queries.clear()
        annotate_outcomes(self.db,b,end);new=len(queries);self.db.set_trace_callback(None)
        self.assertEqual(a['clients'],b['clients'])
        return a,b,old,new

    def test_same_lookup_reuses_sql_without_sharing_mutable_variant_results(self):
        a,b,old,new=self.run_both(self.result())
        self.assertEqual(b['outcomeAnnotation']['cacheHits'],3)
        self.assertEqual(b['outcomeAnnotation']['cacheMisses'],1)
        self.assertEqual(old,new*4)
        first=b['clients'][0]['firstCandidates'][0];other=b['clients'][1]['firstCandidates'][0]
        self.assertEqual(first['observedFuture']['5']['status'],'observed')
        first['observedFuture']['5']['status']='changed'
        self.assertEqual(other['observedFuture']['5']['status'],'observed')

    def test_key_includes_client_hash_lifecycle_and_exact_candidate_time(self):
        r=self.result([self.candidate(),self.candidate(1020),self.candidate(hash='missing'),self.candidate(added=11)])
        r['clients'].append({'clientId':'b','variant':'baseline','firstCandidates':[self.candidate()]})
        _,b,_,_=self.run_both(r)
        self.assertEqual(b['outcomeAnnotation']['cacheMisses'],5)
        self.assertEqual(b['clients'][-1]['firstCandidates'][0]['outcomeAssociation'],'unresolved-lifecycle')

    def test_disappearance_pending_missing_anchor_counter_reset_and_gaps_are_not_zero_returns(self):
        for kind in ('disappeared','missing','reset','gap'):
            with self.subTest(kind=kind):
                self.setUp()
                if kind=='disappeared':
                    self.db.execute('UPDATE runs SET ended_at=1200,end_reason="disappeared",last_seen=1200')
                    self.db.execute('DELETE FROM samples WHERE ts>1200')
                if kind=='missing':self.db.execute('DELETE FROM samples WHERE ts<=1000')
                if kind=='reset':self.db.execute('UPDATE samples SET up=1,down=1 WHERE ts>=1300')
                if kind=='gap':self.db.execute('DELETE FROM samples WHERE ts>1060 AND ts<1300')
                _,b,_,_=self.run_both(self.result(),end=2000)
                c=b['clients'][0]['firstCandidates'][0]
                if kind=='missing':self.assertEqual(c['outcomeAssociation'],'missing-baseline')
                else:
                    self.assertEqual(c['observedFuture']['5']['status'],'censored')
                    self.assertEqual(c['observedFuture']['60']['status'],'pending')
                    self.assertNotIn('uploadGiB',c['observedFuture']['5'])

    def test_lru_is_bounded_and_does_not_cross_invocations(self):
        r={'clients':[{'clientId':'a','variant':'x','firstCandidates':[self.candidate(1000),self.candidate(1020),self.candidate(1040),self.candidate(1000)]}]}
        with patch('replay.ANNOTATION_CACHE_LIMIT',2):
            _,b,_,_=self.run_both(r)
        self.assertEqual(b['outcomeAnnotation']['cacheMisses'],4)
        self.db.execute('DELETE FROM runs')
        c=self.result();annotate_outcomes(self.db,c,5000)
        self.assertEqual(c['clients'][0]['firstCandidates'][0]['outcomeAssociation'],'unresolved-lifecycle')

    def test_deadline_still_checked_for_every_candidate_including_cache_hits(self):
        r=self.result()
        with patch('replay.remaining',side_effect=[1,TimeoutError('budget')]):
            with self.assertRaises(TimeoutError):annotate_outcomes(self.db,r,5000,deadline=time.monotonic()+10)

if __name__=='__main__':unittest.main()
