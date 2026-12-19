"""Decision tests use synthetic tallies and have no access to the live challenge results."""
from copy import deepcopy
import unittest

from controller import select
from games import identical, THRESHOLD
from study import decision


def sample(points=45, lost=0, calls=100, lower=.1):
    return dict(points=points, calls=calls, rate=calls/1000,
                vs_gate=dict(wins_lost=lost,score_delta_pp=dict(opening_95_pct=[lower,1.0])))


class Selection(unittest.TestCase):
    def test_opposite_directions(self):
        self.assertEqual(select(dict(hold4=sample(),rest4=sample(44))),"hold4")
        self.assertEqual(select(dict(hold4=sample(44),rest4=sample())),"rest4")
        self.assertEqual(select(dict(hold4=sample(51,1),rest4=sample())),"rest4")
        self.assertEqual(select(dict(hold4=sample(),rest4=sample(calls=90))),"rest4")
        self.assertEqual(select(dict(hold8=sample(),hold2=sample())),"hold2")

    def test_no_promotion_on_weak_evidence(self):
        lock = dict(eligible=True,candidate="hold4")
        data = dict(gate=sample(44),hold4=sample())
        self.assertTrue(decision(lock,data)["promote"])
        self.assertFalse(decision(dict(lock,eligible=False),data)["promote"])
        for challenge in (sample(lost=1),sample(lower=-.1),sample(lower=0)):
            self.assertFalse(decision(lock,dict(data,hold4=challenge))["promote"])
        other = deepcopy(data)
        other.update(rest4=sample(60),matched=sample(20))
        self.assertEqual(decision(lock,data),decision(lock,other))

    def test_windows_count_only_eligible_turns(self):
        yes,no = [THRESHOLD, True], [THRESHOLD-1,False]
        self.assertTrue(identical("hold4",dict(routing=[yes,yes,[],yes,yes,no])))
        self.assertFalse(identical("hold4",dict(routing=[yes,yes,[],yes,no])))
        self.assertTrue(identical("rest4",dict(routing=[yes,no,[],no,no,yes])))
        self.assertFalse(identical("rest4",dict(routing=[yes,no,[],no,yes])))


if __name__=="__main__":
    unittest.main()
