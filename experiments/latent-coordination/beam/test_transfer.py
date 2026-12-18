import unittest
from pathlib import Path

import torch

import lessons
import stress
import study

HERE = Path(__file__).resolve().parent


class TransferTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        torch.set_num_threads(1)
        cls.student = lessons.read_model(HERE / "models/student.pt")
        cls.teacher = lessons.read_model(HERE / "models/teacher.pt")

    def test_complete_path_metric(self):
        x = study.draw(128, "cpu", torch.Generator().manual_seed(71))
        _, score = study.oracle(x)
        best = score.max(1).values
        computed, total, errors = stress.search(x, 3)
        torch.testing.assert_close(best, computed)
        self.assertEqual(total, 39)
        self.assertEqual(int(errors), 0)
        for width in [1, 2, 3]:
            for model in [None, self.student]:
                chosen, n, _ = stress.search(x, 3, width, model, True)
                self.assertTrue(torch.all(chosen <= best))
                self.assertEqual(n, 3 + 6 * width)

    def test_more_actions(self):
        x = stress.sample(2, 8, "cpu", torch.Generator().manual_seed(71))
        best, total, _ = stress.search(x, 5)
        self.assertEqual(total, 37448)
        picks, n, _ = stress.search(x, 5, 8, self.student, True)
        self.assertEqual(n, 264)
        self.assertTrue(torch.all(picks <= best))

    def test_lesson_is_a_disjoint_mapping(self):
        self.assertNotEqual(lessons.fingerprint(self.student), lessons.fingerprint(self.teacher))
        train, test = lessons.conventions()
        self.assertEqual(len(train), 186)
        self.assertEqual(len(test), 70)
        self.assertEqual(len(torch.cat([train, test]).unique(dim=0)), 256)
        with torch.no_grad():
            examples = lessons.teach(test, torch.Generator().manual_seed(2203), self.teacher)
            expected = (examples[:, :, 0] != examples[:, :, 1]).float()
            torch.testing.assert_close(test, expected)
            x = study.draw(70, "cpu", torch.Generator().manual_seed(2204), True)
            coded = lessons.encode(x, test)
            literal = torch.where(expected[:, None, :, None].bool(), coded.flip(-1), coded)
            torch.testing.assert_close(literal, torch.stack((x[:, :, 16:24], x[:, :, 24:]), -1))


if __name__ == "__main__":
    unittest.main()
