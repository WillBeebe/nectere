"""Run with python3 -B -m unittest discover -s site."""
import json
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

    def test_family_navigation_and_demos(self):
        for asset in ("engineering.html", "fonts.css", "tokens.css", "shell.css", "blueprint.css", "ecosystem.js"):
            target = self.out / asset
            self.assertTrue(target.is_file(), asset)
            self.assertGreater(target.stat().st_size, 0, asset)

        self.assertNotIn("ContainerLabs", self.page)
        self.assertNotIn("MIT License", self.page)
        self.assertIn("Go, Apache-2.0", self.page)
        self.assertIn('href="./engineering.html"', self.page)

        # This product leads, then the other seven in the family's fixed order.
        for name in ("index.html", "engineering.html"):
            nav = re.search(r'<nav class="top" aria-label="Catena ecosystem">(.*?)</nav>',
                            (self.out / name).read_text(encoding="utf-8"), re.S)
            self.assertIsNotNone(nav, name)
            self.assertEqual(re.findall(r">([A-Z][A-Za-z]+)</a>", nav.group(1)), [
                "Nectere", "Catena", "Cogitamus", "Fari", "Comlink", "Nexum", "Memoria", "Eventum",
                "Overview", "Engineering", "README"], name)

        # Every interactive demo keeps the hooks that nectere.js and identity.js look for.
        for marker in (
            'id="work-left"',
            'id="seat-count"',
            'data-hero-mode="recover"',
            'data-pack="elements"',
            'data-bg="krypton"',
            'id="brightness-slider"',
            'data-prog="breakout"',
            'data-fari-turn="F1"',
            'id="nc3-stage"',
            'id="nc4-rack"',
            'id="nc1-discussion"',
            'id="nc5-inline-svg"',
            'id="copy-install-btn"',
            '<noscript>',
        ):
            self.assertIn(marker, self.page)

    def test_loop_demo_matches_the_golden_cases(self):
        """The homepage quotes the loop's own test cases, so the numbers have to agree."""
        cases = json.loads((build.repo / "internal/turnloop/contract/testdata/golden/five_plus_sixty.json")
                           .read_text(encoding="utf-8"))
        script = (self.out / "identity.js").read_text(encoding="utf-8")
        want = [case["expected_decision"]["target_active"] for case in cases["cases"]]
        shown = [int(n) for n in re.findall(r"working: (\d+)", script)]
        self.assertEqual(shown, want)
        self.assertEqual(self.page.count('name="case"'), len(shown))
        self.assertEqual(len(re.findall(r'<path class="t\d on"', self.page)), max(shown))

    def test_second_look_matches_the_replay(self):
        """Thirty turns: ten ordinary, fifteen failed wake-ups, five hidden limits."""
        report = (build.repo / "docs/adaptive-reasoning-and-starter-memoria.md").read_text(encoding="utf-8")
        rows = [next(line for line in report.splitlines() if line.startswith(f"| `{arm}`"))
                for arm in ("1_pass", "2_parallel", "2_sequential_propose_challenge")]
        want = [int(re.search(r"`\d+ / (\d+)` \|", row).group(1)) for row in rows]
        script = (self.out / "identity.js").read_text(encoding="utf-8")
        self.assertEqual([int(n) for n in re.findall(r"wasted: (\d+)", script)], want)
        self.assertEqual(self.page.count('name="look"'), len(want))
        self.assertEqual(self.page.count('data-look="'), 2 * len(want))

    def test_upgrade_links_use_the_release_tag(self):
        """These documents are only on the v2.0.0 tag, so a main link would be dead."""
        for path in ("docs/nectere-2.md", "docs/fari.md#run-a-four-track-fari-5-call"):
            self.assertIn(f"{build.github}/blob/v2.0.0/{path}", self.page)

    def test_identity_assets(self):
        for asset in ("identity.css", "identity.js", "favicon.svg", "device-dark.svg", "device-light.svg"):
            target = self.out / asset
            self.assertTrue(target.is_file(), asset)
            self.assertGreater(target.stat().st_size, 0, asset)

        for marker in (
            'href="./favicon.svg"',
            'href="./fonts.css"',
            'href="./identity.css"',
            'src="./identity.js"',
            'data-project="nectere"',
            '16 neural models fit in 361 KB',
        ):
            self.assertIn(marker, self.page)

        ids = re.findall(r'\bid="([^"]+)"', self.page)
        self.assertEqual(len(ids), len(set(ids)), "duplicate HTML id in index.html")

        for sheet in ("tokens.css", "shell.css", "identity.css", "style.css"):
            css = (self.out / sheet).read_text(encoding="utf-8")
            self.assertNotIn("@import", css, sheet)
            self.assertNotRegex(css, r"url\s*\(", sheet)

        # Typefaces are served from this site, each with its license.
        fonts = (self.out / "fonts.css").read_text(encoding="utf-8")
        for name in re.findall(r'url\("([^"]+)"\)', fonts):
            self.assertRegex(name, r"^fonts/[a-z0-9-]+\.woff2$")
            self.assertEqual((self.out / name).read_bytes()[:4], b"wOF2", name)
        self.assertEqual(len(list((self.out / "fonts").glob("*-OFL.txt"))), 3)
