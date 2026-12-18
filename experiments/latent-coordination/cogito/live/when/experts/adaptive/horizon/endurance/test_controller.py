import unittest

from controller import CAPS, FIRST, LAST, action, features, labels, path, step
from evaluate import category, compare, curve
from live import local_decision
from panel import at
from worker import emitted, recurrence


def sample(j, answer=0, ended=False):
    return dict(n=CAPS[j]-int(ended), active=not ended, open=not ended, rep=.12,
                mark=answer if ended else None, p=[.93 if i==answer else .01 for i in range(8)])


def const_policy(gains):
    models = {}
    for j in range(FIRST, LAST+1):
        n = len(features([sample(i) for i in range(j+1)],j,True))
        bias = gains.get(j,[0.,0.])+[0.,0.,0.,0.]
        models[str(CAPS[j])] = dict(mean=[0.]*n,scale=[1.]*n,weights=[[0.]*n for _ in bias],bias=bias)
    return dict(history=True, models=models, prices=dict(price=0.,fee=0.))


class ControllerTests(unittest.TestCase):
    def test_incomplete_is_not_a_terminal_answer(self):
        r = dict(key=0,x=dict(checks=[sample(i) for i in range(6)]),
                 y=dict(checks=[sample(0,ended=True)]))
        self.assertEqual(curve([r],"x")[-1]["correct"],1)
        self.assertEqual(curve([r],"x")[-1]["explicit"],0)
        self.assertEqual(compare([r],5,True)["only14"],1)
        self.assertEqual(compare([r],5)["both"],1)
        self.assertIs(at(r["y"],5),r["y"]["checks"][0])

    def test_causal(self):
        p = const_policy({FIRST:[.3,.2], FIRST+1:[.1,.9]})
        checks = [sample(i) for i in range(FIRST+2)]
        self.assertEqual(step(checks[:FIRST+1],FIRST,p),"wait")
        with self.assertRaises(ValueError):
            step(checks,FIRST,p)
        # Reading a later checkpoint would raise.
        self.assertEqual(list(path(checks + [None,None],p)), [(FIRST,"wait"),(FIRST+1,"call")])
        row = dict(i=5,n=11,ended=True,checks=checks[:FIRST+1])
        self.assertEqual(local_decision([row],FIRST,p),[5])
        row.update(n=32000,ended=False,key=3)
        self.assertEqual(local_decision([row],FIRST,p),[5])

    def test_end(self):
        p = const_policy({FIRST:[.8, .2]})
        self.assertEqual(list(path([sample(0,ended=True)],p)),[(FIRST,"call")])
        p = const_policy({j:[1.,-.2] for j in range(FIRST,LAST+1)})
        trace = [sample(i) for i in range(6)]
        self.assertEqual(list(path(trace,p))[-1],(LAST,"finish"))
        self.assertEqual(list(path(trace[:3]+[sample(3,ended=True)],p))[-1],(3,"finish"))

    def test_signs(self):
        self.assertEqual(labels(1,0,1),[-1,0,0,0])
        self.assertEqual(labels(0,1,1),[1,1,1,0])
        self.assertEqual(labels(0,0,1),[0,1,0,1])
        self.assertEqual(labels(0,0,0),[0,0,0,0])
        p = [.12,.17,1.,2.,.3,.4]
        self.assertEqual(action(sample(2),2,p,.00,0.),"call")
        self.assertEqual(action(sample(2),2,p,.03,0.),"wait")
        self.assertEqual(action(sample(2),2,p,.13,0.),"finish")

    def test_history_is_letter_invariant(self):
        a = [sample(0),sample(1,1),sample(2,2)]
        b = [sample(0,5),sample(1,3),sample(2,7)]
        for h in (True,False):
            self.assertEqual(features(a,2,h),features(b,2,h))
        b[0] = sample(0,3)
        self.assertEqual(features(a,2,False),features(b,2,False))
        self.assertNotEqual(features(a,2,True),features(b,2,True))

    def test_status(self):
        r = dict(key=1,x=dict(checks=[sample(0),sample(1),sample(2),sample(3,1)]),
                 local=True,peer=True)
        self.assertEqual(category(r),"unfinished")
        self.assertEqual(category(r,3),"correct")
        r["local"] = False
        self.assertEqual(category(r),"peer")
        r["peer"] = False
        self.assertEqual(category(r),"unresolved")

    def test_marker(self):
        class Tokenizer:
            def decode(self,ids,**kw):
                return "".join(chr(x) for x in ids)
        encode = lambda s: list(map(ord,s))
        self.assertEqual(emitted(Tokenizer(), encode("FINAL: D\n~\nFINAL: C\n"),ord("~")),2)
        self.assertIsNone(emitted(Tokenizer(), encode("FINAL: B"),ord("~")))
        self.assertIsNone(emitted(Tokenizer(), encode("~\nFINAL: C or D"),ord("~")))
        self.assertEqual(recurrence(range(300)),0.)
        self.assertGreater(recurrence([0]*300),.99)


if __name__=="__main__":
    unittest.main()
