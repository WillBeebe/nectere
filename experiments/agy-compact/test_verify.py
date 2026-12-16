import unittest

from verify import verify


CANDIDATE = """def merge_spans(spans):
    items = sorted((a, b) for a, b in spans if b > a)
    out = []
    for a, b in items:
        if out and a <= out[-1][1]:
            if b > out[-1][1]:
                out[-1] = (out[-1][0], b)
        else:
            out.append((a, b))
    return out"""


class VerifyTests(unittest.TestCase):
    def test_candidate(self):
        self.assertEqual(verify(CANDIDATE), (True, "ok"))
        inline = CANDIDATE.replace("    items = sorted((a, b) for a, b in spans if b > a)\n", "")
        inline = inline.replace("in items:", "in sorted((a, b) for a, b in spans if b > a):")
        self.assertEqual(verify(inline), (True, "ok"))

    def test_behavior(self):
        for old, new in [
            ("a <=", "a <"), ("if b > a", "if b >= a"),
            ("if b > out[-1][1]", "if b > a"),
            ("out.append((a, b))", "out.append([a, b])"),
            ("items = ", "spans.sort()\n    items = "),
            ("return out", "return spans"),
        ]:
            with self.subTest(new=new):
                self.assertFalse(verify(CANDIDATE.replace(old, new))[0])

    def test_syntax_gate(self):
        for code in [
            "import os", "print(1)", "return spans.__class__", "return merge_spans(spans)",
            "while spans: pass", "for a in spans:\n        for b in spans: return []",
            "for a in spans: spans.sort()", "return sorted(spans, key=len)",
        ]:
            with self.subTest(code=code):
                self.assertEqual(verify("def merge_spans(spans):\n    " + code),
                                 (False, "outside pilot syntax"))
        for source in ("", "def", "x" * 4097, "@sorted\n" + CANDIDATE,
                       CANDIDATE + "\nmerge_spans([])", CANDIDATE.replace("(spans)", "(spans=[])")):
            self.assertFalse(verify(source)[0])

    def test_self_extending_loop_is_bounded(self):
        source = "def merge_spans(spans):\n    xs = [0]\n    for x in xs: xs.append(x)"
        self.assertEqual(verify(source), (False, "TimeoutError"))


if __name__ == "__main__":
    unittest.main()
