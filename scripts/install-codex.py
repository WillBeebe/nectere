"""Publish a built Nectere bundle to the local Codex marketplace."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


def register_marketplace(root):
    index = root / ".agents/plugins/marketplace.json"
    if index.exists():
        current = json.loads(index.read_text())
        sources = [p["source"] for p in current["plugins"] if p["name"] == "codex-nectere"]
        expected = {"source": "local", "path": "./codex-nectere"}
        if current["name"] != "nectere-local" or sources != [expected]:
            sys.exit(f"Conflicting Nectere marketplace in {index}. Use CODEX_PLUGIN_LINK to copy only.")
    else:
        index.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(Path(__file__).resolve().parents[1] / "codex/marketplace.json", index)
    subprocess.run(["codex", "plugin", "marketplace", "add", root], check=True)


def install(bundle, copy_only):
    home = Path(os.environ.get("CODEX_HOME") or Path.home() / ".codex")
    marketplace = home / "plugins/nectere-local"
    dest = Path(copy_only) if copy_only else marketplace / "codex-nectere"
    if not copy_only:
        register_marketplace(marketplace)

    # Prepare the entire replacement before moving an existing install.
    dest.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=dest.parent) as tmp:
        staged = Path(tmp) / "new"
        previous = Path(tmp) / "previous"
        shutil.copytree(bundle, staged, symlinks=True)
        if dest.exists() or dest.is_symlink():
            dest.rename(previous)
        try:
            staged.rename(dest)
            if not copy_only:
                subprocess.run(["codex", "plugin", "add", "codex-nectere@nectere-local"], check=True)
        except BaseException:
            if dest.exists():
                dest.rename(staged)
            if previous.exists() or previous.is_symlink():
                previous.rename(dest)
            raise
    print(f"Installed Codex plugin bundle at {dest}")
    if not copy_only:
        print("Review the five Nectere hooks in Settings > Hooks or /hooks.")


if __name__ == "__main__":
    install(Path(sys.argv[1]), sys.argv[2])
