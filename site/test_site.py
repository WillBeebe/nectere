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
