"""Test local Codex installation without changing the user's Codex configuration."""

import json
import os
from pathlib import Path
import runpy
import subprocess
import tempfile
import unittest
from unittest.mock import patch


install = runpy.run_path(str(Path(__file__).with_name("install-codex.py")))["install"]


class CodexInstallTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.home = self.root / "codex home"
        self.market = self.home / "plugins/nectere-local"
        self.index = self.market / ".agents/plugins/marketplace.json"
        self.bundle = self.root / "bundle"
        self.bundle.mkdir()
        (self.bundle / "hooks.json").write_text("first")
        self.dest = self.market / "codex-nectere"
        env = patch.dict(os.environ, CODEX_HOME=str(self.home))
        env.start()
        self.addCleanup(env.stop)

    @patch("subprocess.run")
    def test_install_and_refresh(self, run):
        install(self.bundle, "")
        index = json.loads(self.index.read_text())
        self.assertEqual(index["name"], "nectere-local")
        plugin = index["plugins"][0]
        self.assertEqual(plugin["name"], "codex-nectere")
        self.assertEqual(self.market / plugin["source"]["path"], self.dest)
        index["plugins"].append({"name": "unrelated"})
        self.index.write_text(json.dumps(index))
        (self.bundle / "hooks.json").write_text("second")
        install(self.bundle, "")
        self.assertEqual(json.loads(self.index.read_text()), index)
        self.assertEqual((self.dest / "hooks.json").read_text(), "second")
        self.assertEqual([c.args[0] for c in run.call_args_list], [
            ["codex", "plugin", "marketplace", "add", self.market],
            ["codex", "plugin", "add", "codex-nectere@nectere-local"],
        ] * 2)

    @patch("subprocess.run")
    def test_failed_refresh_keeps_previous_source(self, run):
        install(self.bundle, "")
        (self.bundle / "hooks.json").write_text("second")
        run.side_effect = [None, subprocess.CalledProcessError(1, "codex")]
        with self.assertRaises(subprocess.CalledProcessError):
            install(self.bundle, "")
        self.assertEqual((self.dest / "hooks.json").read_text(), "first")

    @patch("subprocess.run")
    def test_copy_only_and_conflicting_source(self, run):
        custom = self.root / "custom"
        install(self.bundle, str(custom))
        self.assertTrue((custom / "hooks.json").is_file())
        self.assertFalse(self.home.exists())
        self.index.parent.mkdir(parents=True)
        self.index.write_text('{"name": "nectere-local", "plugins": []}')
        with self.assertRaisesRegex(SystemExit, "Conflicting"):
            install(self.bundle, "")
        self.assertFalse(self.dest.exists())
        run.assert_not_called()


if __name__ == "__main__":
    unittest.main()
