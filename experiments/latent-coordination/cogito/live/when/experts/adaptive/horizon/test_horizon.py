import unittest
from gate import features, predict, choose
from horizon_data import observe, at, answer
from paired_metrics import cluster_ci, diagnostic

def dummy(n):
    return dict(n=n,p=[[.5,.3,.1,.1],[.1,.4,.3,.2],[.1,.2,.3,.4]],rep=[0,.1,.2],open=[1,1,1])


class PolicyChecks(unittest.TestCase):
    def test_no_future_or_answer(self):
        x=dummy(256)
        y=dummy(4096)
        y["p"]+=[[1.,0,0,0]]*4
        y["rep"]+=[.9]*4
        y["open"]+=[0]*4
        y.update(target=0,kind=10)
        self.assertEqual(observe(x,"challenge"),observe(y,"challenge"))
        # EOS at the last observed token is indistinguishable from a longer sequence until decoded.
        self.assertTrue(observe(x,"challenge")["active"])

    def test_finished(self):
        x=dummy(187)
        obs=observe(x,"challenge")
        self.assertFalse(obs["active"])
        self.assertEqual(at(x,4096),x['p'][-1])
        out={"gain":[.7,.21],"remaining":[0,512],"active":False}
        self.assertEqual(choose(out,dict(prices=[0,.22])),0)
        self.assertEqual(choose(out,dict(prices=[0,.20])),2)

    def test_snapshot(self):
        obs=observe(dummy(300),"paired")
        alt=dict(obs,p=[[0,0,0,1]]*2+[obs["p"][-1]],rep=[.8,.5,.4])
        self.assertEqual(features(obs,False),features(alt,False))
        self.assertNotEqual(features(obs,True),features(alt,True))

    def test_class_mapping(self):
        obs=observe(dummy(300),"paired")
        n=len(features(obs,True))
        for outcome in range(8):
            model=dict(history=True,means=[0]*n,scales=[1]*n,
                nets=[[[[0]*n],[0],[[0]]*10,[int(j==outcome)*36 for j in range(10)]]])
            p=predict(obs,model)
            expected=0 if outcome&4 else 1 if outcome&2 else 2 if outcome&1 else 3
            self.assertAlmostEqual(sum(p["classes"]),1)
            self.assertEqual(answer(p["classes"]),expected)
            self.assertAlmostEqual(p["gain"][0],int(bool(outcome&2))-int(bool(outcome&4)))
            self.assertAlmostEqual(p["gain"][1],int(bool(outcome&1))-int(bool(outcome&4)))

    def test_paired_statistics(self):
        self.assertEqual(cluster_ci([("a",1),("a",-1),("b",0)])["ci95"],[0,0])
        self.assertEqual(diagnostic([("peer",[0,.2,.8,0]),("unfinished",[0,.2,.8,0])])["auc"],.5)
        self.assertIsNone(diagnostic([("correct",[1,0,0,0])])["auc"])


if __name__=="__main__":
    unittest.main()
