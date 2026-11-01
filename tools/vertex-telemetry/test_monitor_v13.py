import unittest
from planning import aggregate_planning


class RecoveryGroupTelemetryTests(unittest.TestCase):
    def test_v13_fields_are_additive_and_old_logs_remain_unknown(self):
        old=aggregate_planning([{'window':{},'reclaimPlanning':{}}])
        self.assertEqual(old['recoveryGroupFallbackEvaluations'],0)
        self.assertEqual(old['recoveryGroupFallbackSelections'],0)
        self.assertIsNone(old['latestRecoveryGroupFallback'])
        logs=[{'window':{'recoveryGroupFallbackEvaluations':4,'recoveryGroupFallbackSelections':2},
               'reclaimPlanning':{},'recoveryGroupFallback':{'enabled':True,'active':True,'selected':True}},
              {'window':{'recoveryGroupFallbackEvaluations':1,'recoveryGroupFallbackSelections':0},
               'reclaimPlanning':{},'recoveryGroupFallback':{'enabled':True,'active':False,'selected':False}}]
        new=aggregate_planning(logs)
        self.assertEqual(new['recoveryGroupFallbackEvaluations'],5)
        self.assertEqual(new['recoveryGroupFallbackSelections'],2)
        self.assertEqual(new['latestRecoveryGroupFallback'],logs[-1]['recoveryGroupFallback'])
        self.assertEqual(new['groupPlanReturns'],0)
        self.assertEqual(new['groupPlanCompletions'],0)


if __name__=='__main__':
    unittest.main()
