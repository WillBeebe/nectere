"""CPU-only checks for the synthetic three-action hedge. No checkpoints required."""

import itertools
import unittest

import torch

import study


def draw(n, shifted=False):
    return study.draw(n, "cpu", torch.Generator().manual_seed(404), shifted)


def active(bits):
    return {i for i, flag in enumerate(bits) if flag}


def exhaustive(rows):
    """Independent set simulator, restarting from the root for each action string."""
    initial = active(rows[0][:8])
    moves = [(active(row[8:16]), active(row[16:24]), active(row[24:])) for row in rows]
    best = [-float("inf")] * 3
    traces = []
    for depth in (1, 2, 3):
        level = []
        for path in itertools.product(range(3), repeat=depth):
            state = initial.copy()
            for j in path:
                needed, added, lost = moves[j]
                if needed <= state:
                    state = (state | added) - lost
            level.append([float(i in state) for i in range(8)])
            best[path[0]] = max(best[path[0]], len(state) - depth / 8)
        traces.append(level)
    return traces, best


class ScriptedWorld:
    """Unique scores force both second-level leaders to descend from voice 2."""

    def __init__(self):
        self.visited = []

    def start(self, x):
        return torch.zeros((len(x), 1, 1), dtype=torch.long)

    def step(self, state, _actions):
        parents = state.squeeze(-1)
        self.visited.append(parents.tolist())
        # Root 0, children 1..3, grandchildren 4..12, great-grandchildren 13..39.
        child = (3 * parents[..., None] + torch.arange(1, 4)).flatten(1, 2)
        score = torch.full((40,), 0.5)
        score[1:4] = torch.tensor([1.0, 3.0, 2.0])
        score[7:13] = torch.tensor([4.0, 5.0, 6.0, 7.0, 6.5, 3.0])
        # The globally second-ranked grandchild (11) has the best continuation.
        score[35] = 7.75
        logits = torch.logit(score[child] / 8).unsqueeze(-1).expand(-1, -1, 8)
        return child.unsqueeze(-1), logits


class HedgeTests(unittest.TestCase):
    def test_generator_and_disjoint_shift(self):
        for shifted in (False, True):
            x = draw(512, shifted)
            self.assertEqual(tuple(x.shape), (512, 3, 32))
            self.assertTrue(torch.all((x == 0) | (x == 1)))
            initial, _, gain, loss = x.split(8, -1)
            self.assertTrue(torch.equal(initial, initial[:, :1].expand_as(initial)))
            counts = set(initial.sum(-1).flatten().tolist())
            self.assertEqual(counts, {5} if shifted else {1, 2, 3, 4})
            self.assertFalse((gain * loss).any())

    def test_oracle_matches_all_39_paths(self):
        x = torch.cat([draw(48), draw(48, shifted=True)])
        states, scores = study.oracle(x)
        self.assertEqual([s.shape[1] for s in states], [3, 9, 27])
        for i, rows in enumerate(x.tolist()):
            traces, values = exhaustive(rows)
            self.assertEqual([s[i].tolist() for s in states], traces)
            self.assertEqual(scores[i].tolist(), values)

    def test_wire_targets_have_unique_winners(self):
        from export import fixtures

        x, labels = fixtures()
        self.assertEqual(tuple(x.shape), (1024, 3, 32))
        self.assertTrue((x[:, :, :8].sum(-1) == 5).all())
        _, target = study.oracle(x)
        best = target.amax(-1, keepdim=True)
        self.assertTrue(((target == best).sum(-1) == 1).all())
        self.assertTrue(torch.equal(target.argmax(-1), labels))

    def test_blocked_move_and_early_stop(self):
        # A future gain cannot satisfy its own prerequisite. Delaying an
        # already complete path costs an additional eighth per inert move.
        x = torch.zeros(1, 3, 32)
        x[:, :, 0] = 1
        x[:, 0, 9] = 1
        x[:, 0, 17] = 1
        x[:, 0, 24] = 1
        x[:, 1, 17] = 1
        x[:, 2, 10] = 1
        states, values = study.oracle(x)
        self.assertEqual(states[0][0, 0].tolist(), x[0, 0, :8].tolist())
        self.assertEqual(values.tolist(), [[1.75, 1.875, 1.75]])
        # Only one of the two tied inert roots can gain from the next action.
        # The tie-breaking order is backend dependent.
        pruned = study.beam(x)[0].tolist()
        self.assertEqual(pruned[1], 1.875)
        self.assertEqual(sorted([pruned[0], pruned[2]]), [0.875, 1.75])

    def test_keep_two_is_global_and_preserves_root(self):
        model = ScriptedWorld()
        score = study.beam(draw(1), model, keep=2)
        self.assertEqual(model.visited, [[[0]], [[2, 3]], [[10, 11]]])
        self.assertEqual(sum(len(batch[0]) * 3 for batch in model.visited), 15)
        torch.testing.assert_close(score, torch.tensor([[0.875, 5.75, 7.375]]))

    @torch.no_grad()
    def test_search_shape_and_controls(self):
        x = draw(24)
        states, target = study.oracle(x)
        greedy = states[0].sum(-1)
        with torch.random.fork_rng(devices=[]):
            torch.manual_seed(441)
            model = study.World(8)
            direct = study.Ranker(8)
        self.assertEqual([a.shape for a in model.unroll(x)], [s.shape for s in states])
        for score in (model(x), direct(x), study.Pruned(model)(x), study.beam(x)):
            self.assertEqual(tuple(score.shape), (len(x), 3))
            self.assertTrue(score.isfinite().all())
        for keep in (1, 2, 3):
            exact = study.beam(x, keep=keep)
            self.assertTrue((exact <= target).all())
            self.assertTrue((exact >= greedy - 0.125).all())
            self.assertTrue((study.beam(x, model, keep=keep) <= model(x) + 1e-5).all())
        order = [2, 0, 1]
        for ranker in (model, direct):
            torch.testing.assert_close(ranker(x[:, order]), ranker(x)[:, order])

    def test_ties_unique_and_greedy_failures(self):
        # The second row allows either voice 0 or 1. Voice 2 falls short by 2.
        target = torch.tensor([[1.0, 2.0, 3.0], [3.0, 3.0, 1.0], [1.0, 4.0, 2.0]])
        greedy = torch.tensor([[4.0, 3.0, 2.0], [1.0, 3.0, 2.0], [2.0, 4.0, 1.0]])
        picks = torch.tensor([[1.0, 2.0, 3.0], [1.0, 2.0, 3.0], [1.0, 3.0, 2.0]])
        result = study.summarize(picks, target, greedy)
        self.assertAlmostEqual(result["optimal"], 2 / 3, places=5)
        self.assertAlmostEqual(result["regret"], 2 / 3, places=5)
        self.assertEqual(result["unique"], 1.0)
        self.assertEqual(result["recovered"], 1.0)
        self.assertEqual(study.summarize(greedy, target, greedy)["recovered"], 0.0)
        self.assertEqual(study.summarize(target, target, greedy)["regret"], 0.0)


if __name__ == "__main__":
    unittest.main()
