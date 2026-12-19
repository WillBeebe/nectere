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

    def test_shell_contract_and_assets(self):
        self.assertEqual(self.parsed.body_attrs.get("data-root"), ".")
        self.assertEqual(self.parsed.body_attrs.get("data-project"), "nectere")
        self.assertEqual(self.parsed.body_attrs.get("data-page"), "engineering")
        self.assertIn('data-catena-shell="header"', self.html)
        self.assertIn('data-catena-shell="footer"', self.html)
        for asset in ("tokens.css", "shell.css", "blueprint.css", "ecosystem.js"):
            self.assertIn(f"./{asset}", self.html)
            self.assertTrue((self.out / asset).is_file(), asset)

        eco_js = (self.out / "ecosystem.js").read_text(encoding="utf-8")
        for theme in ("cyanotype", "vellum", "mechanics", "slate-cad"):
            self.assertIn(f'"{theme}"', eco_js)
        for proj in ("Catena", "Comlink", "Nexum", "Fari", "Nectere"):
            self.assertIn(f"'{proj}'", eco_js)

    def test_four_plates_callouts_and_controls(self):
        for n in range(1, 5):
            self.assertIn(f'id="dwg-0{n}"', self.html)
            self.assertIn(f'data-bp-id="cat-nec-00{n}"', self.html)
            self.assertIn(f"CAT-NEC-00{n}", self.html)

        self.assertEqual(len(re.findall(r'class="bp-callout-panel"', self.html)), 4)
        self.assertEqual(len(re.findall(r'data-bp-theme-controls', self.html)), 4)
        self.assertEqual(len(re.findall(r'data-bp-zoom="reset"', self.html)), 4)
        self.assertEqual(len(re.findall(r'data-bp-grid-toggle', self.html)), 4)
        self.assertEqual(len(re.findall(r'data-bp-expand', self.html)), 4)
        self.assertGreaterEqual(len(re.findall(r'data-callout="\d+"', self.html)), 25)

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
        self.assertIn("Go Core · Apache-2.0", self.html)
        for token in banned:
            self.assertNotIn(token, self.html, f"unexpected token {token!r} in engineering.html")


if __name__ == "__main__":
    unittest.main()
