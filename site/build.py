"""Build the dependency-free public Nectere site surface (https://nectere.fyi)."""
from pathlib import Path
import shutil

root = Path(__file__).resolve().parent
out = root / "dist"
out.mkdir(exist_ok=True)

assets = (
    "index.html",
    "style.css",
    "nectere.js",
    "logo.svg",
    "logo-accord-hex.svg",
    "agents.md",
    "favicon.png",
    "favicon.ico",
)
for name in assets:
    src = root / name
    if not src.is_file() or src.stat().st_size == 0:
        raise FileNotFoundError(f"Missing or empty required site asset: {src}")
    shutil.copyfile(src, out / name)

print(f"Built {out}")
