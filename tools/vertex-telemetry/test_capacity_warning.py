import sqlite3
import unittest
from report import capacity_shadow


class Warnings(unittest.TestCase):
    def test_deduplicated_exposure_bounds_and_no_false_actions(self):
        db = sqlite3.connect(':memory:')
        db.execute('CREATE TABLE rss_minutes(minute,client_id,stage,outcome,count)')
        db.executemany('INSERT INTO rss_minutes VALUES(?,?,?,?,?)', [(t,'b','result','accepted',1) for t in range(0,660,60)])
        db.execute("INSERT INTO rss_minutes VALUES(180,'h','result','accepted',100)")
        def event(t,reason='space-low',**changes):
            p = dict(runtimeId='runtime',ruleId='rule',mode='delete',candidate={'reason':reason},freeGiB=38,triggerGiB=50,
                     recoveryGroupFallback={'insufficientDirect':True,'trendReady':True},reclaimPlanning={'eligibleGroups':0})
            return dict(kind='policy-returned',ts=t,payload={**p,**changes})
        events = [event(80),event(100),event(145,'space-critical'),event(300,freeGiB=None),event(350,mode='observe'),
                  event(400,reclaimPlanning={'eligibleGroups':1}),event(474,freeGiB=51),event(480),event(590,'space-critical',runtimeId='other')]
        v=capacity_shadow(db,'b',events,600)
        self.assertEqual((v['signals'],v['episodes'],v['openAtEnd'],v['followedByCritical']),(3,2,1,1))
        self.assertEqual(v['rssAcceptedExposureBounds'],[4,6])
        self.assertEqual(db.total_changes,12)
