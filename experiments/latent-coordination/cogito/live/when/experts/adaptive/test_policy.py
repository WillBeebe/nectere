"""Small CPU checks for budget matching, gate isolation and reproducible replay."""
import itertools
import random
import unittest

from analyze import check, matched, read
from policy import choose, decide, state
from route import model, replay, select


class Checks(unittest.TestCase):
    def test_matched(self):
        rng=random.Random(315)
        for n in range(1,8):
            scores=[[rng.randrange(-5,6) for j in range(2)] for i in range(n)]
            def value(actions):
                return sum(scores[i][a-1] for i,a in enumerate(actions) if a)
            best={}
            for a in itertools.product(range(3),repeat=n):
                key=a.count(1),a.count(2)
                best[key]=max(best.get(key,float("-inf")),value(a))
            for (extra,peer),opt in best.items():
                route=matched(scores,extra,peer)
                self.assertEqual((route.count(1),route.count(2)),(extra,peer))
                self.assertEqual(value(route),opt)

    def test_gates(self):
        self.assertEqual(decide([.04,.16],[.04,.16],24),0)
        self.assertEqual(decide([.5,.1],[.04,.16],24),1)
        self.assertEqual(decide([.5,.1],[.04,.16],23),0)
        self.assertEqual(decide([.5,.9],[.04,.16],24),2)
        obs={"kind":-1,"nt":80,"used":24,"p":[[.25]*4,[.25]*4,[.7,.1,.1,.1]]}
        alt=dict(obs,p=[[.1,.7,.1,.1],[.1,.1,.1,.7],obs["p"][2]])
        self.assertEqual(state(obs,False),state(alt,False))
        self.assertNotEqual(state(obs,True),state(alt,True))
        self.assertEqual(state(obs,True)[:5],[0.]*5)

    def test_checkpoint(self):
        check("frozen.json")
        w=read("weights.json")
        for key,count in (("history",3560),("snapshot",1448)):
            nets=w[key]["nets"]
            self.assertEqual(sum(len(row) if isinstance(row,list) else 1
                for net in nets for layer in net for row in layer),count)
        for r in read("cal.json")["rows"]:
            obs={k:r[k] for k in ("kind","nt","used","p")}
            self.assertEqual(choose(obs,w),choose(r,w))
            self.assertNotEqual(select(obs,w["history"],False)[0],2)

    def test_replay(self):
        gate=model()
        for i,mode in ((27,"finish"),(49,"continue_8b"),(1,"consult_14b")):
            decision=replay(i,gate,True)
            self.assertEqual(decision["path"],mode)
            self.assertEqual(decision["answer"],decision["key"])
        self.assertEqual(replay(1,gate,False)["path"],"continue_8b")


if __name__=="__main__":
    unittest.main()
