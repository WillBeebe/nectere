"""Black-box checks of the generated examples, using linear scans as a second oracle."""
import hashlib
import itertools
import json
import unittest

if __package__:
    from .challenge import cases, oracle
else:
    from challenge import cases, oracle


def scan(case):
    node = case["key"]
    for step, rel in enumerate(case["path"]):
        targets = [v for r, k, v in case["rows"] if (r, k) == (rel, node)]
        if not targets:
            return None, step
        if len(targets) != 1:
            raise AssertionError("multiple next hops")
        node = targets[0]
    return node, None


def bits(a, b):
    return (a ^ b).bit_count()


class ChallengeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.groups = {}
        digest = hashlib.sha256()
        labels = lambda c: (c["domain"], c["kind"])
        for tag, group in itertools.groupby(cases(), labels):
            if tag in cls.groups:
                raise AssertionError("noncontiguous group")
            batch = cls.groups[tag] = list(group)
            for case in batch:
                line = json.dumps(case, sort_keys=True, separators=(",", ":")) + "\n"
                digest.update(line.encode("ascii"))
        cls.sha = digest.hexdigest()

    def test_manifest_and_oracle(self):
        self.assertEqual(self.sha, "10b2501305931b24973e1a7e2d1a3c8c5fc15be1885a5dd213f623c27e36e8fb")
        self.assertEqual(len(self.groups), 80)
        missing = 0
        for (domain, kind), group in self.groups.items():
            self.assertIn(domain, ("project", "people"))
            self.assertEqual(len(group), 64)
            depth, variant = kind.split("_", 1)
            for c in group:
                self.assertEqual(set(c), {"domain", "kind", "rows", "key", "path", "expected"})
                self.assertEqual(depth, "h" + str(len(c["path"])))
                self.assertEqual(len(c["rows"]), 64)
                self.assertEqual(len({(r, k) for r, k, _ in c["rows"]}), 64)
                fields = [c["key"], *c["path"], *itertools.chain.from_iterable(c["rows"])]
                self.assertTrue(all(type(v) is int and 0 <= v < 65536 for v in fields))
                target, failed = scan(c)
                self.assertEqual(target, c["expected"])
                failure = {"missing_start": 0, "missing_end": len(c["path"]) - 1, "unknown": 0}
                self.assertEqual(failed, failure.get(variant))
                missing += failed is not None
        self.assertEqual(missing, 1152)

    def test_pairing(self):
        for domain in ("project", "people"):
            for depth in (1, 2, 3, 5):
                for i in range(64):
                    def item(name):
                        return self.groups[domain, f"h{depth}_{name}"][i]

                    base, shuffled = item("base"), item("shuffled")
                    self.assertNotEqual(base["rows"], shuffled["rows"])
                    self.assertEqual(sorted(base["rows"]), sorted(shuffled["rows"]))
                    self.assertEqual(base["expected"], shuffled["expected"])
                    for variant in ("alias", "renamed"):
                        x = item(variant)
                        rel, obj = {}, {}
                        for (r, k, v), (rr, kk, vv) in zip(base["rows"], x["rows"]):
                            self.assertEqual(rel.setdefault(r, rr), rr)
                            self.assertEqual(obj.setdefault(k, kk), kk)
                            self.assertEqual(obj.setdefault(v, vv), vv)
                        self.assertEqual(len(set(rel.values())), 8)
                        self.assertEqual(len(set(obj.values())), 8)
                        self.assertEqual(obj[base["key"]], x["key"])
                        self.assertEqual(list(map(rel.get, base["path"])), x["path"])
                        self.assertEqual(obj[base["expected"]], x["expected"])
                        if variant == "alias":
                            self.assertEqual(set(rel.values()), set(obj.values()))
                            self.assertEqual(x["key"], x["path"][0])
                            self.assertIn(x["key"], (0, 65535))
                        else:
                            self.assertTrue((set(rel) | set(obj)).isdisjoint(set(rel.values()) | set(obj.values())))

                    for name in ("key", "relation", "edit", "missing_start", "missing_end"):
                        other = item(name)
                        def fields(row):
                            return [row["key"], *row["path"], *itertools.chain.from_iterable(row["rows"])]
                        self.assertEqual(sum(bits(a, b) for a, b in zip(fields(base), fields(other))), 1)
                        self.assertNotEqual(base["expected"], other["expected"])
                    if depth > 1:
                        reverse = item("reverse")
                        self.assertEqual(base["path"][::-1], reverse["path"])
                        self.assertNotEqual(base["expected"], reverse["expected"])

    def test_zero_and_conflict(self):
        self.assertEqual(oracle([(0, 1, 0), (7, 0, 65535)], 1, [0, 7]), 65535)
        self.assertEqual(oracle([(0, 1, 0)], 1, [0]), 0)
        with self.assertRaises(ValueError):
            oracle([(1, 2, 3), (1, 2, 4)], 2, [1])


if __name__ == "__main__":
    unittest.main()
