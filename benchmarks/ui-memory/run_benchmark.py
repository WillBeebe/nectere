#!/usr/bin/env python3
"""Headless Chromium CDP benchmark comparing origin/main (1fd54702) vs perf/ui-memory-100x.

Measures Active, Post-Scroll, and Post-Occlusion browser JS heap, DOM node count,
SVG graph nodes, live canvases, canvas backing pixels, and network transfer bytes.
"""

import asyncio
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

import websockets

ORIGIN_REV = "1fd54702"
TOKEN = "bench-tok-100x"


class CDPClient:
    def __init__(self, ws_url: str):
        self.ws_url = ws_url
        self.ws = None
        self.next_id = 1
        self.pending = {}
        self.recv_task = None

    async def __aenter__(self):
        self.ws = await websockets.connect(self.ws_url, max_size=32 * 1024 * 1024)
        self.recv_task = asyncio.create_task(self._recv_loop())
        return self

    async def __aexit__(self, *_):
        if self.recv_task:
            self.recv_task.cancel()
        if self.ws:
            await self.ws.close()

    async def _recv_loop(self):
        try:
            async for raw in self.ws:
                msg = json.loads(raw)
                cid = msg.get("id")
                if cid and cid in self.pending:
                    fut = self.pending.pop(cid)
                    if not fut.done():
                        if "error" in msg:
                            fut.set_exception(RuntimeError(f"CDP error: {msg['error']}"))
                        else:
                            fut.set_result(msg.get("result", {}))
        except asyncio.CancelledError:
            pass
        except Exception:
            for fut in self.pending.values():
                if not fut.done():
                    fut.set_exception(RuntimeError("CDP connection closed"))

    async def call(self, method: str, params: dict | None = None, session_id: str | None = None):
        cid = self.next_id
        self.next_id += 1
        req = {"id": cid, "method": method, "params": params or {}}
        if session_id:
            req["sessionId"] = session_id
        fut = asyncio.get_running_loop().create_future()
        self.pending[cid] = fut
        await self.ws.send(json.dumps(req))
        return await asyncio.wait_for(fut, timeout=60.0)


def run_cmd(cmd, cwd: Path):
    res = subprocess.run(cmd, cwd=str(cwd), capture_output=True, text=True)
    if res.returncode != 0:
        raise RuntimeError(f"Command failed ({' '.join(cmd)}):\n{res.stdout}\n{res.stderr}")
    return res.stdout.strip()


def wait_for_runtime(data_dir: Path, log_path: Path, proc: subprocess.Popen, timeout_s: float = 45.0) -> int:
    rt_path = data_dir / "runtime.json"
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        if proc.poll() is not None:
            log_txt = log_path.read_text() if log_path.exists() else ""
            raise RuntimeError(f"dag-runner exited early (code={proc.returncode}):\n{log_txt[-2000:]}")
        if rt_path.exists():
            try:
                rt = json.loads(rt_path.read_text())
                port = int(rt.get("port", 0))
                if port > 0:
                    req = urllib.request.Request(
                        f"http://127.0.0.1:{port}/api/health",
                        headers={"X-Sidecar-Token": TOKEN},
                    )
                    with urllib.request.urlopen(req, timeout=2) as r:
                        if r.status == 200:
                            return port
            except Exception:
                pass
        time.sleep(0.2)
    log_txt = log_path.read_text() if log_path.exists() else ""
    raise RuntimeError(f"Timed out waiting for runtime.json in {data_dir}:\n{log_txt[-2000:]}")


def wait_for_devtools_ws(user_data_dir: Path, timeout_s: float = 20.0) -> str:
    port_file = user_data_dir / "DevToolsActivePort"
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        if port_file.exists():
            lines = [ln.strip() for ln in port_file.read_text().splitlines() if ln.strip()]
            if len(lines) >= 2:
                return f"ws://127.0.0.1:{lines[0]}{lines[1]}"
        time.sleep(0.1)
    raise RuntimeError(f"Timed out waiting for DevToolsActivePort in {user_data_dir}")


def terminate_group(proc: subprocess.Popen | None):
    if not proc or proc.poll() is not None:
        return
    try:
        os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
        proc.wait(timeout=5)
    except Exception:
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        except Exception:
            pass


COLLECT_JS = """
(() => {
  const N = window.__nectere || {};
  const canvases = Array.from(document.querySelectorAll('canvas'));
  let canvasPixels = 0;
  let activeCanvases = 0;
  const canvasDetails = [];
  for (const c of canvases) {
    const w = c.width || 0;
    const h = c.height || 0;
    const px = w * h;
    canvasPixels += px;
    if (px > 0) activeCanvases += 1;
    canvasDetails.push({ cls: String(c.className || ''), w, h });
  }
  const svgNodes = document.querySelectorAll('.g-node').length;
  const svgEdges = document.querySelectorAll('.g-edge').length;
  const foGyros = document.querySelectorAll('foreignObject canvas').length;
  const membersDom = (document.getElementById('members-list')?.children || []).length;
  const boardDom = (document.getElementById('board-feed')?.children || []).length;
  const proofsDom = (document.getElementById('proofs-list')?.children || []).length;
  const switcherDom = (document.getElementById('swarm-switcher-list')?.children || []).length;
  const resEntries = performance.getEntriesByType('resource');
  let transferBytes = 0;
  let decodedBytes = 0;
  const jsLoaded = [];
  for (const e of resEntries) {
    transferBytes += e.transferSize || 0;
    decodedBytes += e.decodedBodySize || 0;
    if (e.name && e.name.includes('.js')) jsLoaded.push(e.name.split('/').pop().split('?')[0]);
  }
  const storeState = N.store?.getState?.();
  return {
    domTotal: document.getElementsByTagName('*').length,
    svgNodes,
    svgEdges,
    foGyros,
    canvases: canvases.length,
    activeCanvases,
    canvasPixels,
    canvasDetails,
    dagCanvasActive: Boolean(document.querySelector('.dag-canvas-layer')),
    gyroOverlayActive: Boolean(document.querySelector('.gyro-overlay-canvas')),
    membersDom,
    boardDom,
    proofsDom,
    switcherDom,
    transferBytes,
    decodedBytes,
    jsLoaded: Array.from(new Set(jsLoaded)),
    swarmCount: storeState?.swarms?.list?.length || 0,
    activeCachedSwarms: storeState?.active?.byId ? Object.keys(storeState.active.byId).length : 0,
    occluded: document.documentElement.getAttribute('data-host-occluded') || '0',
  };
})()
"""


async def sample_state(cdp: CDPClient, sid: str) -> dict:
    await cdp.call("HeapProfiler.collectGarbage", {}, session_id=sid)
    await asyncio.sleep(0.25)
    perf = await cdp.call("Performance.getMetrics", {}, session_id=sid)
    metrics = {m["name"]: m["value"] for m in perf.get("metrics", [])}
    ev = await cdp.call(
        "Runtime.evaluate",
        {"expression": COLLECT_JS, "returnByValue": True},
        session_id=sid,
    )
    dom_stats = ev.get("result", {}).get("value", {})
    return {
        "js_heap_used_mb": round(metrics.get("JSHeapUsedSize", 0) / (1024 * 1024), 3),
        "js_heap_total_mb": round(metrics.get("JSHeapTotalSize", 0) / (1024 * 1024), 3),
        "cdp_dom_nodes": int(metrics.get("Nodes", 0)),
        "layout_count": int(metrics.get("LayoutCount", 0)),
        "recalc_style_count": int(metrics.get("RecalcStyleCount", 0)),
        **dom_stats,
    }


async def benchmark_target(label: str, url: str, flagship_id: str, chrome_dir: Path) -> dict:
    chrome_bin = shutil.which("google-chrome") or shutil.which("chromium")
    if not chrome_bin:
        raise RuntimeError("google-chrome not found in PATH")

    chrome_log = chrome_dir.parent / f"{chrome_dir.name}.log"
    chrome_dir.mkdir(parents=True, exist_ok=True)
    cmd = [
        chrome_bin,
        "--headless=new",
        "--no-sandbox",
        "--disable-dev-shm-usage",
        "--no-first-run",
        "--no-proxy-server",
        "--password-store=basic",
        "--disable-extensions",
        "--disable-features=NetworkServiceSandbox,HttpsUpgrades",
        "--enable-webgl",
        "--use-gl=angle",
        "--use-angle=swiftshader",
        "--ignore-gpu-blocklist",
        "--remote-debugging-port=0",
        f"--user-data-dir={chrome_dir}",
        "--window-size=1280,900",
        "about:blank",
    ]
    clog_f = open(chrome_log, "w")
    chrome_proc = subprocess.Popen(
        cmd,
        stdout=subprocess.DEVNULL,
        stderr=clog_f,
        start_new_session=True,
    )
    clog_f.close()
    try:
        ws_url = wait_for_devtools_ws(chrome_dir)
        async with CDPClient(ws_url) as cdp:
            tgt = await cdp.call("Target.createTarget", {"url": url})
            tid = tgt["targetId"]
            att = await cdp.call("Target.attachToTarget", {"targetId": tid, "flatten": True})
            sid = att["sessionId"]

            await cdp.call("Runtime.enable", {}, session_id=sid)
            await cdp.call("Performance.enable", {}, session_id=sid)
            await cdp.call("HeapProfiler.enable", {}, session_id=sid)

            # Wait for UI boot and initial swarm selection.
            print(f"[bench]   waiting for {label} UI boot...", file=sys.stderr)
            for _ in range(80):
                await asyncio.sleep(0.25)
                chk = await cdp.call(
                    "Runtime.evaluate",
                    {
                        "expression": "Boolean(window.__nectere && (window.__nectere.state?.activeSwarm || window.__nectere.store?.getState?.()?.active?.selectedId || document.querySelectorAll('.g-node, .dag-canvas-layer').length > 0))",
                        "returnByValue": True,
                    },
                    session_id=sid,
                )
                if chk.get("result", {}).get("value"):
                    break

            # Ensure flagship swarm is selected and overview graph is settled.
            await cdp.call(
                "Runtime.evaluate",
                {
                    "expression": f"""(async () => {{
                      const N = window.__nectere;
                      if (N?.swarm?.selectSwarm) await N.swarm.selectSwarm({json.dumps(flagship_id)});
                      else document.querySelector('[data-tab="swarm"]')?.click();
                    }})()""",
                    "awaitPromise": True,
                },
                session_id=sid,
            )
            await asyncio.sleep(2.0)
            active = await sample_state(cdp, sid)

            # Phase 2: open Team/Detail dialog + Switcher, exercise deep scroll through Members, Board, Proofs, Blackboard.
            await cdp.call(
                "Runtime.evaluate",
                {
                    "expression": """(async () => {
                      document.getElementById('btn-swarm-switcher')?.click();
                      await new Promise(r => setTimeout(r, 250));
                      const swList = document.getElementById('swarm-switcher-list');
                      if (swList && swList.scrollHeight > swList.clientHeight) {
                        swList.scrollTop = Math.floor(swList.scrollHeight * 0.6);
                        swList.dispatchEvent(new Event('scroll'));
                      }
                      document.getElementById('btn-swarm-team')?.click();
                      await new Promise(r => setTimeout(r, 300));
                      for (const st of ['members', 'board', 'proofs', 'blackboard']) {
                        const btn = document.querySelector('[data-subtab="' + st + '"]');
                        if (btn) btn.click();
                        await new Promise(r => setTimeout(r, 350));
                        for (const id of ['members-list', 'board-feed', 'proofs-list', 'blackboard-list']) {
                          const el = document.getElementById(id);
                          if (el && el.scrollHeight > el.clientHeight) {
                            el.scrollTop = Math.floor(el.scrollHeight * 0.5);
                            el.dispatchEvent(new Event('scroll'));
                            await new Promise(r => setTimeout(r, 150));
                            el.scrollTop = Math.floor(el.scrollHeight * 0.9);
                            el.dispatchEvent(new Event('scroll'));
                          }
                        }
                      }
                    })()""",
                    "awaitPromise": True,
                },
                session_id=sid,
            )
            await asyncio.sleep(1.0)
            post_scroll = await sample_state(cdp, sid)

            # Phase 3: close Team modal & Switcher, trigger host occlusion + visibilitychange, and wait past 15s COLD_SHED_DELAY_MS.
            await cdp.call(
                "Runtime.evaluate",
                {
                    "expression": """(() => {
                      const dlg = document.getElementById('plan-detail');
                      if (dlg && typeof dlg.close === 'function') dlg.close();
                      if (!document.getElementById('swarm-switcher-popover')?.classList.contains('hidden')) {
                        document.getElementById('btn-swarm-switcher')?.click();
                      }
                      document.documentElement.setAttribute('data-host-occluded', '1');
                      try { Object.defineProperty(document, 'hidden', { configurable: true, get: () => true }); } catch (_) {}
                      document.dispatchEvent(new Event('visibilitychange'));
                      window.dispatchEvent(new CustomEvent('nectere:host-visibility', { detail: { occluded: true } }));
                    })()""",
                },
                session_id=sid,
            )
            await asyncio.sleep(17.0)
            post_occlusion = await sample_state(cdp, sid)

            return {
                "label": label,
                "active": active,
                "post_scroll": post_scroll,
                "post_occlusion": post_occlusion,
            }
    finally:
        terminate_group(chrome_proc)


def start_dag_runner(binary: Path, home_dir: Path, data_dir: Path, plugin_root: Path) -> tuple[subprocess.Popen, int]:
    home_dir.mkdir(parents=True, exist_ok=True)
    log_path = home_dir / "runner.log"
    env = os.environ.copy()
    env["HOME"] = str(home_dir)
    env["PLUGIN_ROOT"] = str(plugin_root)
    env["PLUGIN_DATA"] = str(data_dir)
    env["NECTERE_DATA_DIR"] = str(data_dir)
    env["ANTIGRAVITY_EXECUTABLE_DATA_DIR"] = str(data_dir)
    env["CLAUDE_CONFIG_DIR"] = str(home_dir / "claude-cfg")
    env["ANTIGRAVITY_SIDECAR_WEB_PORT"] = "0"
    env["ANTIGRAVITY_SIDECAR_UI_TOKEN"] = TOKEN
    env["NECTERE_HOST"] = "claude"
    env["NECTERE_COMLINK_ALLOWED_PARENTS"] = ""
    env["NECTERE_DISABLE_COMLINK"] = "1"
    env["NECTERE_LIVE_ASSETS"] = "0"
    log_f = open(log_path, "w")
    proc = subprocess.Popen(
        [str(binary), "--daemon", "--host", "claude"],
        env=env,
        stdout=log_f,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    log_f.close()
    port = wait_for_runtime(data_dir, log_path, proc)
    return proc, port


def format_markdown(results: dict) -> str:
    main_r = results["origin_main"]
    perf_r = results["perf_ui_memory_100x"]

    def row(metric: str, m_val, p_val):
        return f"| {metric} | {m_val} | {p_val} |"

    lines = [
        "# UI Memory 100x Headless Chromium Benchmark",
        "",
        f"Compared `origin/main` (`{ORIGIN_REV}`) vs `perf/ui-memory-100x` on an identical seeded SQLite swarm dataset "
        f"({results['seed']['tasks']} tasks, {results['seed']['members']} members, {results['seed']['board_entries']} board posts, "
        f"{results['seed']['blackboard_count']} blackboard entries, {results['seed']['extra_swarms']} extra swarms).",
        "",
    ]
    for phase in ("active", "post_scroll", "post_occlusion"):
        m = main_r[phase]
        p = perf_r[phase]
        lines += [
            f"## Phase: `{phase}`",
            "",
            f"| Metric | origin/main (`{ORIGIN_REV}`) | perf/ui-memory-100x |",
            "|---|---:|---:|",
            row("JS Heap Used (MiB)", m["js_heap_used_mb"], p["js_heap_used_mb"]),
            row("JS Heap Total (MiB)", m["js_heap_total_mb"], p["js_heap_total_mb"]),
            row("CDP DOM Nodes", m["cdp_dom_nodes"], p["cdp_dom_nodes"]),
            row("SVG `.g-node` Count", m["svgNodes"], p["svgNodes"]),
            row("SVG `.g-edge` Count", m["svgEdges"], p["svgEdges"]),
            row("Active Canvases / Total", f"{m['activeCanvases']}/{m['canvases']}", f"{p['activeCanvases']}/{p['canvases']}"),
            row("Canvas Backing Pixels", m["canvasPixels"], p["canvasPixels"]),
            row("Network Transfer (Bytes)", m["transferBytes"], p["transferBytes"]),
            row("Decoded Resource (Bytes)", m["decodedBytes"], p["decodedBytes"]),
            row("Cached Active Swarms", m["activeCachedSwarms"], p["activeCachedSwarms"]),
            "",
        ]
    return "\n".join(lines)


def main():
    repo_root = Path(__file__).resolve().parents[2]
    out_dir = Path(__file__).resolve().parent
    tmp_root = Path(tempfile.mkdtemp(prefix="nectere-ui-bench-"))
    wt_main = tmp_root / "wt-main"
    runner_main = None
    runner_perf = None

    try:
        print(f"[bench] Seeding shared dataset in {tmp_root / 'seed-data'}...", file=sys.stderr)
        seed_raw = run_cmd(
            ["go", "run", "./benchmarks/ui-memory/seed", "--data-dir", str(tmp_root / "seed-data")],
            cwd=repo_root,
        )
        seed_info = json.loads(seed_raw)
        flagship_id = seed_info["flagship_swarm_id"]

        shutil.copytree(tmp_root / "seed-data", tmp_root / "data-main")
        shutil.copytree(tmp_root / "seed-data", tmp_root / "data-perf")

        print(f"[bench] Creating temporary worktree for {ORIGIN_REV}...", file=sys.stderr)
        run_cmd(["git", "worktree", "add", "--detach", str(wt_main), ORIGIN_REV], cwd=repo_root)

        bin_main = tmp_root / "dag-runner-main"
        bin_perf = tmp_root / "dag-runner-perf"
        print("[bench] Building dag-runner (origin/main)...", file=sys.stderr)
        run_cmd(["go", "build", "-o", str(bin_main), "./cmd/dag-runner"], cwd=wt_main)
        print("[bench] Building dag-runner (perf/ui-memory-100x)...", file=sys.stderr)
        run_cmd(["go", "build", "-o", str(bin_perf), "./cmd/dag-runner"], cwd=repo_root)

        # Clean up worktree immediately after building binary.
        run_cmd(["git", "worktree", "remove", "--force", str(wt_main)], cwd=repo_root)

        plugin_stub = tmp_root / "plugin-stub"
        (plugin_stub / "agents").mkdir(parents=True, exist_ok=True)

        print("[bench] Benchmarking origin/main in headless Chromium...", file=sys.stderr)
        runner_main, port_main = start_dag_runner(bin_main, tmp_root / "home-main", tmp_root / "data-main", plugin_stub)
        url_main = f"http://127.0.0.1:{port_main}/?view=aux&token={TOKEN}&swarm={flagship_id}"
        res_main = asyncio.run(benchmark_target(ORIGIN_REV, url_main, flagship_id, tmp_root / "chrome-main"))
        terminate_group(runner_main)
        runner_main = None

        print("[bench] Benchmarking perf/ui-memory-100x in headless Chromium...", file=sys.stderr)
        runner_perf, port_perf = start_dag_runner(bin_perf, tmp_root / "home-perf", tmp_root / "data-perf", plugin_stub)
        url_perf = f"http://127.0.0.1:{port_perf}/?view=aux&token={TOKEN}&swarm={flagship_id}"
        res_perf = asyncio.run(benchmark_target("perf/ui-memory-100x", url_perf, flagship_id, tmp_root / "chrome-perf"))
        debug_mem = {}
        try:
            req = urllib.request.Request(
                f"http://127.0.0.1:{port_perf}/api/debug/memory",
                headers={"X-Sidecar-Token": TOKEN},
            )
            with urllib.request.urlopen(req, timeout=3) as r:
                debug_mem = json.loads(r.read().decode())
        except Exception:
            pass
        terminate_group(runner_perf)
        runner_perf = None

        report = {
            "seed": seed_info,
            "origin_main": res_main,
            "perf_ui_memory_100x": res_perf,
            "server_debug_memory_perf": debug_mem,
        }
        (out_dir / "results.json").write_text(json.dumps(report, indent=2) + "\n")
        md = format_markdown(report)
        (out_dir / "README.md").write_text(md)
        print(md)
    finally:
        terminate_group(runner_main)
        terminate_group(runner_perf)
        if wt_main.exists():
            try:
                run_cmd(["git", "worktree", "remove", "--force", str(wt_main)], cwd=repo_root)
            except Exception:
                pass
        shutil.rmtree(tmp_root, ignore_errors=True)


if __name__ == "__main__":
    main()
