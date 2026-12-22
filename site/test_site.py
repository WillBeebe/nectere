"""Run with python3 -B -m unittest discover -s site."""
from pathlib import Path
import re
import tempfile
import unittest
from urllib.parse import urlsplit

import build


class SiteLinks(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.out = Path(tmp.name)
        self.ref = "ab" * 20
        build.build(self.out, self.ref)
        self.page = (self.out / "index.html").read_text(encoding="utf-8")

    def test_local_destinations(self):
        ids = set(re.findall(r'\bid="([^"]+)"', self.page))
        for url in re.findall(r'(?:href|src)="([^"]+)"', self.page):
            link = urlsplit(url)
            if link.scheme:
                self.assertEqual(link.scheme, "https", url)
            elif link.path:
                self.assertTrue((self.out / link.path.lstrip("/")).is_file(), url)
            else:
                self.assertIn(link.fragment, ids, url)

    def test_player_assets(self):
        self.assertIn('href="./player/index.html"', self.page)
        player = self.out / "player"
        html = (player / "index.html").read_text(encoding="utf-8")
        for url in re.findall(r'(?:href|src)="([^"]+)"', html):
            self.assertTrue((player / url).is_file(), url)

    def test_guide_destinations(self):
        web = f"{build.github}/blob/{self.ref}/docs/fari.md#coordination-over-comlink"
        brief = (self.out / "agents.md").read_text(encoding="utf-8")
        self.assertIn(web, self.page)
        self.assertIn(web, brief)
        self.assertIn('href="./docs/fari.md"', self.page)
        self.assertIn("https://nectere.fyi/docs/fari.md", brief)
        guide = (self.out / "docs/fari.md").read_text(encoding="utf-8")
        self.assertIn("## Coordination over Comlink", guide)
        self.assertIn(f"/blob/{self.ref}/docs/scriptum.md#edit-with-codex", guide)
        self.assertIn(f"/tree/{self.ref}/internal/faritext", guide)
        self.assertNotRegex(guide, r"\]\((?!https://|#)")
        with self.assertRaises(FileNotFoundError):
            build.source_link("docs/missing-guide.md", self.ref)

    def test_ecosystem_rail_and_features_preserved(self):
        for asset in ("engineering.html", "tokens.css", "shell.css", "blueprint.css", "ecosystem.js"):
            target = self.out / asset
            self.assertTrue(target.is_file(), asset)
            self.assertGreater(target.stat().st_size, 0, asset)

        self.assertNotIn("ContainerLabs", self.page)
        self.assertNotIn("Go Core · MIT", self.page)
        self.assertIn("Go Core · Apache-2.0", self.page)
        self.assertIn('aria-label="Catena ecosystem"', self.page)
        self.assertIn('href="./engineering.html"', self.page)
        self.assertIn("data-eco-theme-toggle", self.page)

        rail_match = re.search(r'<nav class="eco-rail"[^>]*>(.*?)</nav>', self.page, re.S)
        self.assertIsNotNone(rail_match)
        rail_labels = re.findall(r'<span>(Catena|Nectere|Cogitamus|Fari|Comlink|Nexum|Memoria|Eventum)</span>', rail_match.group(1))
        self.assertEqual(rail_labels, ["Catena", "Nectere", "Cogitamus", "Fari", "Comlink", "Nexum", "Memoria", "Eventum"])

        # Preserve hero overview band, KPI cards, 4-plate bridge, and all original interactive demos.
        for marker in (
            'class="hero-band"',
            'class="kpi-strip"',
            'class="bp-bridge-grid"',
            'data-pack="elements"',
            'data-bg="krypton"',
            'id="brightness-slider"',
            'data-prog="breakout"',
            'data-fari-turn="F1"',
            'id="nc5-inline-svg"',
            'id="copy-install-btn"',
        ):
            self.assertIn(marker, self.page)

    def test_live_loom_identity_assets(self):
        for asset in ("identity.css", "identity.js", "favicon.svg", "device-dark.svg", "device-light.svg"):
            target = self.out / asset
            self.assertTrue(target.is_file(), asset)
            self.assertGreater(target.stat().st_size, 0, asset)

        for marker in (
            'href="./favicon.svg"',
            'href="./identity.css"',
            'src="./identity.js"',
            'data-world="nectere"',
            'data-cid-mount="nectere"',
            'data-cid-device="nectere"',
            '<noscript>',
            '16 neural models fit in 361 KB',
        ):
            self.assertIn(marker, self.page)

        ids = re.findall(r'\bid="([^"]+)"', self.page)
        self.assertEqual(len(ids), len(set(ids)), "duplicate HTML id in index.html")

        id_css = (self.out / "identity.css").read_text(encoding="utf-8")
        self.assertNotIn("@import", id_css)
        self.assertNotRegex(id_css, r"url\s*\(")
