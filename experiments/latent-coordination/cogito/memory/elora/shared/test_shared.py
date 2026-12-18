import unittest
from collections import Counter

from follow import fresh
from score import language_key, trace
from world import (CHOICES, HOT, POOL, WIDTH, contribute, edits, note, order,
                   path, probes, requests, roots)


class SharedMemory(unittest.TestCase):
    def test_literal_updates(self):
        labels=[note(t,i) for t in range(10) for i in range(10)]
        self.assertEqual(len(CHOICES),100)
        for text,target in labels+fresh():
            self.assertEqual(language_key(text),target)
            self.assertNotEqual(target,0)
        self.assertEqual(Counter(y for _,y in labels)[1],14)

    def test_coverage(self):
        items=requests()
        self.assertEqual(len({x["key"] for x in items}),1000)
        self.assertEqual(Counter((x["age"],x["form"],x["pos"]) for x in items),
                         Counter({(t,f,p):10 for t in range(10) for f in range(5) for p in (0,1)}))
        for x in items:
            self.assertIn(x["key"],roots(x["age"])[int(x["hops"]==3)])

    def test_merge_and_retractions(self):
        state={}
        for t in range(10):
            assert len(set(order(t)))==10
            writes=[contribute(t,i,note(t,i)[1]) for i in order(t)]
            for b in writes:
                self.assertEqual(len(b),WIDTH)
                state.update(b)
            self.assertTrue(all(state[key]==dict(writes[-1])[key] for key in HOT))
            for i in range(10):
                self.assertEqual(state[CHOICES[10*t+i]],91000+note(t,i)[1])
        self.assertEqual(len(state),79900)
        self.assertEqual(len(POOL),75700)
        qs=probes({},state,9,False)
        self.assertEqual(len({r["id"] for r in qs}),400)
        for r in qs:
            self.assertEqual(sum(v>0 for v in r["after"]),int(r["group"][-1]))
        final=state.copy()
        for i in range(10):
            final.update(edits(i))
        changes=0
        for item in requests():
            k=item["key"]
            changes+=trace(state,k)[0]!=trace(final,k)[0]
            self.assertEqual(path(final,k),trace(final,k)[1])
        self.assertEqual(changes,655)
        self.assertEqual(sum(bool(v) for v in final.values()),71177)


if __name__=="__main__":
    unittest.main()
