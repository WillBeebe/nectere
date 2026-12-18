"""Independent cross-checks against source and a linear scan of each integer board."""
from collections import Counter
import hashlib
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import freeze
import real


class FieldLinks(unittest.TestCase):
    def test_frozen_from_pinned_git(self):
        raw = freeze.extract()
        snapshot = freeze.HERE / "snapshot.json"
        self.assertEqual(hashlib.sha256(snapshot.read_bytes()).hexdigest(),
                         "9b2fd8006bf128d324cdefdbe694d765adfccb7a5a50c96a1bfb387d49de7103")
        self.assertEqual(freeze.freeze(), snapshot.read_text())
        direct = {(k, label): (v, file, line) for k, label, v, file, line in raw}
        self.assertEqual(len(direct), len(raw))
        queries = iter(real.cases())
        distinct = set()
        seen = set()
        for board, _, ids, relations in real._boards():
            for start, field, end, filename, line in board["facts"]:
                self.assertEqual(direct[start,field], (end,filename,line))
                seen.add((start,field))
            # Resolve the original names against all tracked declarations. A missing
            # edge must be missing even before sampling the 500-row board.
            for start, path in board["queries"]:
                key = start
                for i, label in enumerate(path):
                    if (key,label) not in direct:
                        self.assertEqual(i, len(path)-1)
                        key = None
                        break
                    key = direct[key,label][0]
                    self.assertTrue(key)
                case = next(queries)
                self.assertEqual(case["key"], ids[start])
                self.assertEqual(case["path"],[relations[r] for r in path])
                self.assertEqual(case["expected"], None if key is None else ids[key])
                distinct.add((start,tuple(path)))
        self.assertIsNone(next(queries,None))
        self.assertEqual((len(seen),len(distinct)), (1557,2000))

    def test_integer_walk(self):
        counts = Counter()
        zero_fields = set()
        for case in real.cases():
            rows = case["rows"]
            self.assertEqual(len(rows),500)
            self.assertEqual(len({(r,k) for r,k,_ in rows}),500)
            self.assertTrue(all(0 <= n <= 65535 for row in rows for n in row))
            key = case["key"]
            for i,relation in enumerate(case["path"]):
                if relation == 0:
                    zero_fields.add("relation")
                if key == 0:
                    zero_fields.add("node")
                matches = [v for r,k,v in reversed(rows) if r == relation and k == key]
                if not matches:
                    self.assertEqual(i,len(case["path"])-1)
                    key = None
                    break
                self.assertEqual(len(matches),1)
                key = matches[0]
            self.assertEqual(key, case["expected"])
            self.assertEqual(case["kind"], f'go_hop{len(case["path"])}')
            counts[len(case["path"]),key is None] += 1
        self.assertEqual(zero_fields, {"node","relation"})
        self.assertEqual(counts, Counter({(h,miss):count for h,count in [(1,340),(2,340),(3,320)]
                                         for miss in [False,True]}))


if __name__ == "__main__":
    unittest.main()
