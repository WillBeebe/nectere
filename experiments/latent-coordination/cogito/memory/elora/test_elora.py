import unittest
from audit_world import audit, evidence, path, reverse_room
from score import stat, verify_row
from world import MAX, SEEDS, roots, world


class TestMemory(unittest.TestCase):
    def test_balanced_worlds(self):
        result=audit(13)
        self.assertEqual(result["visibility"],dict(expired=80,visible=80,short_visible=20))
        self.assertEqual(result["prompts"],160)
        self.assertEqual(result["controls"]["always_unknown"],32)

    def test_queries(self):
        for seed in SEEDS:
            w=world(seed,13)
            self.assertTrue(2*MAX<=len(w["first"])*13<2*MAX+13)
            log=w["first"]+w["more"]+w["updates"]
            final=dict(log)
            for q in w["qs"]:
                truth=reverse_room(log,q["id"])
                packet=evidence(q,final,roots(q,w["first"],seed),seed)
                self.assertEqual(len(packet),20)
                self.assertEqual(path(dict(packet),q["id"])[0],truth)

    def test_correction_and_forgetting(self):
        log=[(10000,20000),(20000,91001),(20000,91002),(20000,0)]
        self.assertEqual([reverse_room(log[:i],10000) for i in (1,2,3,4)],
                         [0,91001,91002,0])

    def test_readout_invariants(self):
        row=dict(pred=1,logits=[0,1,0,0,0,0,0,0],cached=0,used=40959,
                 wall_us=11,total_us=9,encode_us=1)
        verify_row(row,MAX)
        for change in (dict(used=40960),dict(cached=40959),dict(pred=0),
                       dict(logits=[float("nan")]*8),dict(total_us=15)):
            with self.assertRaises(AssertionError):
                verify_row(dict(row,**change),MAX)

    def test_percentile(self):
        self.assertEqual(stat(range(1,101)),dict(n=100,median=50.5,p95=95,mean=50.5))
