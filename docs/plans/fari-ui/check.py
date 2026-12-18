"""Refresh the offline example with --sync. Test its interactions with --chrome PATH."""
import argparse
from html import escape
import json
import re
import subprocess
import tempfile
from pathlib import Path

here = Path(__file__).resolve().parent
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--sync", action="store_true")
parser.add_argument("--wire", type=Path, help="Fari wire directory for checking the existing Fari 4 subset")
parser.add_argument("--chrome", type=Path, help="Chrome or Chromium executable")
args = parser.parse_args()

page = here / "index.html"
html = page.read_text(encoding="utf-8")
fixture = json.loads((here / "contract.json").read_text(encoding="utf-8"))
source = (here / "task_steps.fari.txt").read_text(encoding="utf-8")
updated = html
for name, obj in [("fixture", fixture), ("source", source)]:
    data = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).replace("<", r"\u003c")
    marker = f'<script type="application/json" id="{name}">'
    start = updated.index(marker) + len(marker)
    end = updated.index("</script>", start)
    updated = updated[:start] + data + updated[end:]
if updated != html:
    if not args.sync:
        raise SystemExit("Preview inputs changed. Run check.py --sync to update index.html.")
    page.write_text(updated, encoding="utf-8")
if source[source.index("export surface"):].rstrip() not in (here.parent / "fari-ui.md").read_text(encoding="utf-8"):
    raise SystemExit("The surface in the proposal differs from the example.")
print("Example inputs and source match the proposal.")
if args.wire:
    with tempfile.TemporaryDirectory() as directory:
        tmp = Path(directory)
        program = tmp / "model.fari"
        program.write_text(source.split("export surface")[0], encoding="utf-8")
        generated = tmp / "model.go"
        subprocess.run(["go", "-C", str(args.wire), "run", "./cmd/faric", "go", "-package",
                        "tasksteps", "-o", str(generated), str(program)], check=True)
        lines = ['package tasksteps', 'import "testing"', 'func TestTables(t *testing.T) {']
        for name, enum in [("theme", "Style"), ("tone", "Bucket")]:
            cases = fixture["plan"]["types"][enum][1:]
            table = fixture["plan"]["tables"][name]
            if set(cases) != set(table):
                raise SystemExit(f"Incomplete {name} table.")
            for case in cases:
                if not re.fullmatch("[A-Za-z]+", case):
                    raise SystemExit("Invalid fixture case name.")
                lines.append(f'if v, err := {name}({enum}{case}); err != nil || '
                             f'v != {json.dumps(table[case])} {{ t.Fatal("{case}", v, err) }}')
        test_go = tmp / "model_test.go"
        test_go.write_text("\n".join(lines + ["}"]), encoding="utf-8")
        subprocess.run(["go", "test", str(generated), str(test_go)], check=True)
        print("The existing Fari 4 subset compiles and both lookup tables agree with Go.")
if not args.chrome:
    raise SystemExit(0)

checks = """
<script>
function check(ok, message) {
  if (!ok) throw Error(message);
}
check($('check').textContent.includes('match the fixture'), 'initial HTML and bindings');
check(!$('strip').querySelector('api'), 'escaped label');
const second = $('strip').querySelectorAll('button')[1];
second.focus();
second.click();
check(second.getAttribute('aria-pressed')==='true' && second===document.activeElement, 'selection');
$('stale').click();
check($('kind').textContent==='Click declined' && second.getAttribute('aria-pressed')==='true', 'stale action');
second.click();
check(second.getAttribute('aria-pressed')==='false' && $('event').textContent.includes('"3"'), 'fresh binding');
$('advance').click();
check($('strip').querySelector('progress').value===50, 'new model');
for (const b of document.querySelectorAll('nav button')) {
  b.click();
  check($('inspect').textContent && b.getAttribute('aria-pressed')==='true','inspector');
}
$('reset').click();
check(frame.html===expected.html, 'reset');
const passive = structuredClone(input);
passive.segments[0].target = {tag:'Passive'};
check(project(passive).bindings.length===3 && project(passive).html.includes('role="img"'), 'passive');
check(project({...input,segments:[]}).html==='', 'empty');
check(document.documentElement.scrollWidth<=innerWidth,'page overflow');
parent.document.documentElement.dataset.passed=String(innerWidth);
</script>
"""
with tempfile.TemporaryDirectory() as directory:
    tmp = Path(directory)
    test = tmp / "test.html"
    page_html = escape(updated.replace("</body>", checks + "</body>"))
    for width in (1280, 390):
        # Chrome can clamp its outer window to desktop minimums. The iframe
        # exercises the exact layout width and reports the actual innerWidth.
        test.write_text(f'<!doctype html><meta charset="utf-8"><iframe width="{width}" '
                        f'height="950" srcdoc="{page_html}"></iframe>', encoding="utf-8")
        command = [str(args.chrome), "--headless", "--no-first-run", "--no-default-browser-check",
                   f"--user-data-dir={tmp / 'profile'}", f"--window-size={width},950",
                   "--dump-dom", test.as_uri()]
        out = subprocess.run(command, capture_output=True, text=True, timeout=30, check=True)
        if f'data-passed="{width}"' not in out.stdout:
            raise SystemExit(f"Browser checks failed at {width}px.\n{out.stderr[-1500:]}")
        print(f"Browser interaction checks passed at {width}px.")
