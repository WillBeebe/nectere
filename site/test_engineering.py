"""Regression tests for Nectere engineering blueprints (python3 -B -m unittest discover -s site)."""
from html.parser import HTMLParser
from pathlib import Path
import re
import tempfile
import unittest
from urllib.parse import unquote, urlsplit

import build


class _PageInspector(HTMLParser):
    def __init__(self, html):
        super().__init__(convert_charrefs=False)
        self.ids = []
        self.links = []
        self.body_attrs = {}
        self.feed(html)
        self.close()

    def handle_starttag(self, tag, attrs):
        attr_map = dict(attrs)
        if tag == "body":
            self.body_attrs = attr_map
        if "id" in attr_map:
            self.ids.append(attr_map["id"])
        for key in ("href", "src"):
            if key in attr_map and attr_map[key]:
                self.links.append(attr_map[key])


class EngineeringBlueprintsTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.out = Path(tmp.name)
        self.ref = "ab" * 20
        build.build(self.out, self.ref)
        self.eng_path = self.out / "engineering.html"
        self.html = self.eng_path.read_text(encoding="utf-8")
        self.parsed = _PageInspector(self.html)

    def test_page_contract_and_assets(self):
        self.assertEqual(self.parsed.body_attrs.get("data-root"), ".")
        self.assertEqual(self.parsed.body_attrs.get("data-project"), "nectere")
        self.assertEqual(self.parsed.body_attrs.get("data-page"), "engineering")
        for asset in ("fonts.css", "tokens.css", "shell.css", "blueprint.css", "identity.css", "ecosystem.js"):
            self.assertIn(f"./{asset}", self.html)
            self.assertTrue((self.out / asset).is_file(), asset)
        nav = re.search(r'<nav class="top".*?</nav>', self.html, re.S).group(0)
        for name in ("Catena", "Comlink", "Nexum", "Fari", "Nectere", "Cogitamus", "Memoria", "Eventum"):
            self.assertIn(f">{name}</a>", nav)

    def test_drawings_and_numbered_notes(self):
        for name in ("models", "ring", "loop", "four-track", "dwg-01", "dwg-02", "dwg-03", "dwg-04",
                     "benchmarks", "mcp-tools"):
            self.assertIn(name, self.parsed.ids)

        # Notes run from 1 without a gap, and each numeral in a drawing leads to one.
        notes = [int(i[1:]) for i in self.parsed.ids if re.fullmatch(r"c\d+", i)]
        self.assertEqual(notes, list(range(1, len(notes) + 1)))
        self.assertGreaterEqual(len(notes), 25)
        numerals = [int(n) for n in re.findall(r'<a class="no" href="#c(\d+)"', self.html)]
        self.assertTrue(numerals)
        self.assertLessEqual(set(numerals), set(notes))

    def test_loop_reference_matches_the_policy(self):
        """Every question, answer, action and reason in the Fari policy is on the page."""
        policy = (build.repo / "internal/turnloop/contract/policy.fari").read_text(encoding="utf-8")
        loop = self.html[self.html.index('id="loop"'):self.html.index('id="four-track"')]
        for name, count in (("dimensions", 8), ("dispositions", 4), ("actions", 18), ("reasons", 38)):
            words = re.search(rf'^set valid_{name} "([^"]+)"', policy, re.M).group(1).split()
            self.assertEqual(len(words), count, name)
            for word in words:
                self.assertRegex(loop, rf"\b{word}\b", name)

    def test_second_look_matches_the_policy_and_report(self):
        """The rules, reasons and replay numbers come from the policy file and the report."""
        page = self.html[self.html.index('id="second-look"'):self.html.index('id="four-track"')]
        policy = (build.repo / "internal/turnloop/contract/deliberation.fari").read_text(encoding="utf-8")
        reasons = re.search(r'^set valid_eligibility_rejections "([^"]+)"', policy, re.M).group(1).split()
        self.assertEqual(len(reasons), 11)
        rules = set(re.findall(r'grant "((?:skip|challenge|stop|single)_\w+)"', policy))
        self.assertEqual(len(rules), 16)
        for word in [*reasons, *sorted(rules)]:
            self.assertRegex(page, rf"\b{word}\b")
        report = (build.repo / "docs/adaptive-reasoning-and-starter-memoria.md").read_text(encoding="utf-8")
        for arm, p50, p95 in (("1_pass", "0.206", "0.888"), ("2_parallel", "0.367", "1.869"),
                              ("2_sequential_propose_challenge", "0.244", "0.780")):
            row = next(line for line in report.splitlines() if line.startswith(f"| `{arm}`"))
            self.assertIn(f"{p50} / {p95}", row)
            self.assertIn(f"{p50} ms", page)
            self.assertIn(f"{p95} ms", page)

    def test_all_35_mcp_tools_documented(self):
        tools_go = (build.repo / "internal/mcp/tools.go").read_text(encoding="utf-8")
        registered = set(re.findall(r'Name:\s+"(nex_[a-z0-9_]+)"', tools_go))
        self.assertEqual(len(registered), 35)
        for name in sorted(registered):
            self.assertIn(name, self.html)

    def test_links_and_svg_refs_resolve(self):
        id_counts = {k: self.parsed.ids.count(k) for k in set(self.parsed.ids)}
        dups = {k: v for k, v in id_counts.items() if v > 1}
        self.assertEqual(dups, {})
        id_set = set(self.parsed.ids)

        for ref in re.findall(r'url\([\'"]?#([^\'")]+)', self.html):
            self.assertIn(ref, id_set, f"missing SVG def id #{ref}")

        for url in self.parsed.links:
            parts = urlsplit(url)
            if parts.scheme:
                self.assertEqual(parts.scheme, "https", url)
            elif parts.path:
                self.assertTrue((self.out / unquote(parts.path).lstrip("/")).is_file(), url)
            elif parts.fragment:
                self.assertIn(unquote(parts.fragment), id_set, url)

    def test_no_mock_wip_or_private_artifacts(self):
        banned = (
            "ContainerLabs",
            "../shared/",
            "../fari/",
            "agent-brief",
            "Topography",
            "Fast-Start",
            "BenchmarkTopography",
            "Unbounded",
            "unbounded",
            "6d13f87a",
            "~/" + "repos/",
            "/Us" + "ers/",
            "fairi.fyi",
            "ecosystem-mocks",
            "DESIGN_SYSTEM.md",
            "El" + "ora",
        )
        self.assertIn("Go, Apache-2.0", self.html)
        for token in banned:
            self.assertNotIn(token, self.html, f"unexpected token {token!r} in engineering.html")


if __name__ == "__main__":
    unittest.main()
