"""Synthetic trace fixtures only. Never read the experiment outputs or load models."""
from hashlib import sha256
import json
from pathlib import Path
import tempfile
import unittest

if __package__:
    from .verify_traces import CAPS, CONTEXT, GROUPS, REVISIONS, verify
else:
    from verify_traces import CAPS, CONTEXT, GROUPS, REVISIONS, verify


def example(group, model):
    rows = []
    for split, size in GROUPS[group]:
        for i in range(size):
            # Include a short stop, stops on a boundary, one late stop and one timeout.
            stop = {0: 1024, 1: 2000, 2: 32768, 3: 32769}.get(i, 12 if model == '8B' else 30)
            if group == "test":
                stop = 9  # Fully idle later timings.
            checks = []
            for cap in CAPS:
                n = min(stop, cap)
                active = stop > cap
                checks.append(dict(n=n, active=active, rep=0.0, open=active,
                                   mark=None if active else i % 8, p=[0.125] * 8))
                if not active:
                    break
            rows.append(dict(split=split, i=i, nt=128+i, n=n, ended=not active, checks=checks))
    timings = []
    for j, cap in enumerate(CAPS):
        prev = CAPS[j-1] if j else 0
        active = [r for r in rows if len(r["checks"]) > j]
        timings.append(dict(cap=cap, n=len(active),
                            extra=sum(min(r["n"], cap) - prev for r in active),
                            seconds=1.25 if active else 0))
    return dict(rows=rows, timings=timings)


def dump(obj):
    return json.dumps(obj, separators=(",", ":")).encode()


class TraceTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        for file in ("worker.py", "puzzles.py"):
            (self.root / file).write_text("# fixture\n")
        for model, rev in REVISIONS.items():
            files = ["worker.py", "puzzles.py"]
            for group in GROUPS:
                name = f"{model.lower()}_{group}.json"
                files.append(name)
                (self.root / name).write_bytes(dump(example(group, model)))
            manifest = dict(model=model, revision=rev, caps=CAPS, context=CONTEXT,
                            torch='2', transformers='4', vllm='0.11', gpu='fixture',
                            files={f: sha256((self.root / f).read_bytes()).hexdigest() for f in files})
            (self.root / (model.lower() + "_manifest.json")).write_bytes(dump(manifest))
        self.meta = self.root / "8b_manifest.json"
        self.fit = self.root / "8b_fit.json"
        self.original = self.fit.read_bytes()

    def test_complete_idle_and_cap_boundaries(self):
        docs = verify(self.root)
        self.assertEqual(len(docs), 4)
        self.assertEqual(sum(len(doc["rows"]) for doc in docs.values()), 640)
        self.assertFalse(docs["8b_fit.json"]["rows"][3]["ended"])

    def test_sources_and_artifacts_bound(self):
        for name in ("worker.py", "puzzles.py", "14b_test.json", "8b_fit.json"):
            path = self.root / name
            raw = path.read_bytes()
            path.write_bytes(raw + b" ")
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, "SHA-256"):
                verify(self.root)
            path.write_bytes(raw)

    def test_manifest_and_duplicate_keys(self):
        raw = self.meta.read_bytes()
        for key, value in [("revision", "other"), ("model", "14B"), ("caps", [1024]),
                           ("context", 65536), ("files", {}), ("vllm", "")]:
            self.meta.write_bytes(dump({**json.loads(raw), key: value}))
            with self.subTest(key=key), self.assertRaises(ValueError):
                verify(self.root)
        self.meta.write_bytes(b'{"gpu":"fixture",' + raw[1:])
        with self.assertRaisesRegex(ValueError, "duplicate"):
            verify(self.root)

    def replace(self, doc):
        # Update the digest to test content validation independently of hashing.
        raw = dump(doc)
        self.fit.write_bytes(raw)
        meta = json.loads(self.meta.read_bytes())
        meta["files"][self.fit.name] = sha256(raw).hexdigest()
        self.meta.write_bytes(dump(meta))

    def test_invalid_content_even_with_matching_hash(self):
        for path, value in [
            (("rows",), []), (("timings",), []), (("rows", 160, "split"), "fit"),
            (("rows", 1, "i"), 0), (("rows", 0, "nt"), CONTEXT),
            (("rows", 3, "n"), 1), (("rows", 0, "ended"), False),
            (("rows", 2, "checks"), []), (("rows", 0, "extra_text"), "forbidden"),
            (("timings", 0, "extra"), 42), (("timings", 1, "n"), 0),
            (("timings", 3, "cap"), 512), (("timings", 0, "seconds"), 0),
            (("timings", 1, "seconds"), float("inf")),
        ]:
            doc = json.loads(self.original)
            target = doc
            for key in path[:-1]:
                target = target[key]
            target[path[-1]] = value
            self.replace(doc)
            with self.subTest(path=path), self.assertRaises(ValueError):
                verify(self.root)

    def test_checkpoint_invariants(self):
        for key, value in [
            ("active", False), ("active", 1), ("n", 900), ("n", 1025),
            ("p", [1.0]), ("p", [0.1]*8), ("p", [1.1, -0.1] + [0.0]*6),
            ("p", [float("nan")] * 8), ("p", [True] + [0.0]*7),
            ("rep", -1), ("rep", 0.5), ("mark", 1), ("mark", 8), ("open", 1),
        ]:
            doc = json.loads(self.original)
            doc["rows"][3]["checks"][0][key] = value
            self.replace(doc)
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                verify(self.root)

    def test_closure_and_final_marker(self):
        doc = json.loads(self.original)
        c = doc["rows"][3]["checks"][0]
        c["open"] = False
        self.replace(doc)
        with self.assertRaisesRegex(ValueError, "reopened"):
            verify(self.root)
        doc = json.loads(self.original)
        doc["rows"][0]["checks"][0]["mark"] = 8
        self.replace(doc)
        with self.assertRaisesRegex(ValueError, "marker"):
            verify(self.root)

    def test_paired_prompt_lengths(self):
        doc = json.loads(self.original)
        doc["rows"][0]["nt"] += 1
        self.replace(doc)
        with self.assertRaisesRegex(ValueError, "paired"):
            verify(self.root)


if __name__ == "__main__":
    unittest.main()
