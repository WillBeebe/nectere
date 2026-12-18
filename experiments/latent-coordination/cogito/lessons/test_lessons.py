import unittest

import torch

from interaction import generate, panel, targets
from model import HERE, SEEDS, boundary, load, select, traces, truth, worlds
from replay import handle, rule, shuffled


class Tests(unittest.TestCase):
    def test_private_traces_and_split(self):
        train, hold = worlds()
        self.assertEqual((len(train), len(hold)), (360, 72))
        self.assertTrue((train[:, :2].sum(-1) != 9).all())
        self.assertEqual(len(hold[:, :2].unique(dim=0)), 6)
        for data in (train, hold):
            t = traces(data)
            self.assertTrue((t[:, 0, :, 1] == 0).all())
            self.assertTrue((t[:, 1, :, 0] == 0).all())
            self.assertTrue((t[..., :2].sum(-1) > 0).all())
            self.assertTrue((t[..., :2].prod(-1) == 0).all())
            examples = select(t, boundary(t))
            q = torch.cartesian_prod(torch.arange(1, 8), torch.arange(1, 8))
            q = q[None].expand(len(data), -1, -1)
            self.assertTrue(torch.equal(rule(examples, q), truth(data, q)))

    def test_missing_teacher_cannot_leak(self):
        _, w = worlds()
        student = load(HERE / 'models' / f'{SEEDS[0]}.pt')[2]
        self.assertFalse(any(p.requires_grad for p in student.parameters()))
        t = traces(w)
        given = select(t, boundary(t))
        changed = given.clone()
        changed[:, 1] = changed[:, 1].roll(1, 0)
        q = panel(len(w))
        self.assertTrue(torch.equal(handle(student, given, q, 'a_only'),
                                    handle(student, changed, q, 'a_only')))
        p = shuffled(len(w))
        self.assertTrue(torch.equal(p.sort().values, torch.arange(len(w))))
        self.assertFalse((p == torch.arange(len(w))).any())

    def test_query_is_never_an_example(self):
        w, d, anchor, answer = generate(worlds()[1])
        inputs = panel(len(w))
        self.assertFalse((inputs == anchor).all(-1).any())
        self.assertTrue((inputs > 0).all())
        self.assertEqual(len(inputs[0].unique(dim=0)), 48)
        self.assertTrue(torch.equal(answer.reshape(-1,3).sort(1).values, torch.arange(3).expand(72,3)))
        y, active = targets(w, d, inputs)
        self.assertEqual(int(active.sum()), 1800)
        self.assertEqual(int((~active).sum()), 8568)
        self.assertTrue((y != y.view(72,3,48).roll(1,1).reshape_as(y)).eq(active).all())


if __name__ == "__main__":
    torch.set_num_threads(1)
    unittest.main()
