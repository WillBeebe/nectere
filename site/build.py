"""Build the dependency-free public Nectere site surface (https://nectere.fyi)."""
from html import escape
import json
import os
from pathlib import Path
import re
import shutil
from urllib.parse import urlsplit, urlunsplit

root = Path(__file__).resolve().parent
repo = root.parent
github = "https://github.com/WillBeebe/nectere"

assets = (
    "index.html",
    "engineering.html",
    "fonts.css",
    "tokens.css",
    "shell.css",
    "blueprint.css",
    "style.css",
    "identity.css",
    "nectere.js",
    "identity.js",
    "ecosystem.js",
    "logo.svg",
    "logo-accord-hex.svg",
    "device-dark.svg",
    "device-light.svg",
    "agents.md",
    "favicon.svg",
    "favicon.png",
    "favicon.ico",
    "player/index.html",
    "player/logo.svg",
    "player/player.css",
    "player/sound.js",
    "player/execution.js",
    "player/player.js",
    "fonts/instrument-sans.woff2",
    "fonts/instrument-sans-OFL.txt",
    "fonts/ibm-plex-mono-400.woff2",
    "fonts/ibm-plex-mono-500.woff2",
    "fonts/ibm-plex-mono-600.woff2",
    "fonts/ibm-plex-mono-OFL.txt",
    "fonts/kanit-600.woff2",
    "fonts/kanit-600-italic.woff2",
    "fonts/kanit-700-italic.woff2",
    "fonts/kanit-OFL.txt",
)


def source_link(path, ref):
    """Use the same revision as the deployed example, including for nested guide links."""
    target = urlsplit(path)
    file = (repo / target.path).resolve()
    relative = file.relative_to(repo)
    if not file.exists():
        raise FileNotFoundError(f"Broken repository link: {path}")
    kind = "tree" if file.is_dir() else "blob"
    url = f"{github}/{kind}/{ref}/{relative.as_posix()}"
    return urlunsplit(("", "", url, target.query, target.fragment))


def build(out, ref="main"):
    if ref != "main" and not re.fullmatch(r"[0-9a-f]{40}", ref):
        raise ValueError("Invalid Git commit SHA")
    out.mkdir(exist_ok=True)
    version = json.loads((repo / "plugin.json").read_text(encoding="utf-8"))["version"]
    for name in assets:
        src = root / name
        if not src.is_file() or src.stat().st_size == 0:
            raise FileNotFoundError(f"Missing or empty required site asset: {src}")
        (out / name).parent.mkdir(parents=True, exist_ok=True)
        if name in ("index.html", "engineering.html", "agents.md"):
            text = src.read_text(encoding="utf-8").replace("{{SOURCE_VERSION}}", "v" + escape(version))
            text = re.sub(re.escape(github + "/blob/main/") + r'([^"\s)]+)',
                          lambda m: source_link(m[1], ref), text)
            (out / name).write_text(text, encoding="utf-8")
        else:
            shutil.copyfile(src, out / name)

    # The plain-text copy lives outside GitHub, so resolve repository-relative links.
    guide = (repo / "docs/fari.md").read_text(encoding="utf-8")
    guide = re.sub(r'(?<=\]\()(?!https?://|#)([^)\s]+)(?=\))',
                   lambda m: source_link("docs/" + m[1], ref), guide)
    (out / "docs").mkdir(exist_ok=True)
    (out / "docs/fari.md").write_text(guide, encoding="utf-8")


if __name__ == "__main__":
    build(root / "dist", os.environ.get("VERCEL_GIT_COMMIT_SHA") or "main")
    print(f"Built {root / 'dist'}")
