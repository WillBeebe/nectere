"""Compare the two progress renderers in one build. Both include Fari controls."""

import argparse
import asyncio
import json
import os
from pathlib import Path
import shutil
from statistics import median
import subprocess
import tempfile

from run_benchmark import (
    CDPClient, TOKEN, run_cmd, start_dag_runner, terminate_group, wait_for_devtools_ws,
)

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
PROBE = (HERE / "fari_steps.js").read_text()
SNAPSHOT = """(() => {
  const N = window.__nectere, C = N._swarmInternals, bar = document.querySelector('#sw-step-bar');
  const assets = suffix => performance.getEntriesByType('resource')
    .filter(r => r.name.endsWith(suffix)).map(r => [r.decodedBodySize, r.encodedBodySize]);
  return {
    ...C.fariSteps.status(), controls: N.fariControls.status().mounted.length,
    segments: bar.querySelectorAll('button').length, width: bar.offsetWidth,
    style: N.ui.getProgressStyle(), tasks: Object.keys(C.view().activeSwarm.tasks).length,
    runtimeBytes: assets('app-fari.js'), planBytes: assets('task-steps.v2.json')
  };
})()"""


async def sample(cdp, url, mode):
    target = await cdp.call("Target.createTarget", {"url": "about:blank"})
    attach = await cdp.call("Target.attachToTarget", {**target, "flatten": True})

    async def call(method, **params):
        return await cdp.call(method, params, session_id=attach["sessionId"])

    async def evaluate(source):
        result = await call("Runtime.evaluate", expression=source, awaitPromise=True, returnByValue=True)
        if "exceptionDetails" in result:
            raise RuntimeError(str(result["exceptionDetails"])[:500])
        return result["result"].get("value")

    async def snapshot():
        state = await evaluate(SNAPSHOT)
        assert state["controls"] == 5 and state["mounted"] == (mode == "steps"), state
        assert state["style"] == "hatch" and state["width"] > 0, state
        assert state["segments"] == 64 and state["tasks"] == 96, state
        assert len(state["runtimeBytes"]) == 1 and len(state["planBytes"]) == int(mode == "steps"), state
        await call("HeapProfiler.collectGarbage")
        await call("HeapProfiler.collectGarbage")
        return {**state, **await call("Runtime.getHeapUsage"), **await call("Memory.getDOMCounters")}

    for domain in ("Page", "Runtime", "HeapProfiler"):
        await call(domain + ".enable")
    await call("Page.navigate", url=url)
    for _ in range(100):
        await asyncio.sleep(0.1)
        if await evaluate("""!!(window.__nectere?._swarmInternals?.view()?.activeSwarm &&
            window.__nectere.store.getState().prefs.loaded && window.__nectere.fariControls)"""):
            break
    await evaluate('window.__nectere.ui.setProgressStyle("hatch",{persist:false});true')
    await asyncio.sleep(1.5)
    active = await snapshot()
    micro = await evaluate(PROBE)
    await asyncio.sleep(0.1)
    return dict(mode=mode, active=active, micro=micro, post=await snapshot())


async def run(browser, pairs):
    results = []
    with tempfile.TemporaryDirectory(prefix="nectere-fari-") as work:
        tmp = Path(work)
        seed = json.loads(run_cmd(["go", "run", "./benchmarks/ui-memory/seed",
                                   "--data-dir", str(tmp / "seed")], cwd=ROOT))
        binary = tmp / "dag-runner"
        run_cmd(["go", "build", "-o", str(binary), "./cmd/dag-runner"], cwd=ROOT)
        plugin = tmp / "plugin"
        (plugin / "agents").mkdir(parents=True)
        servers = {}
        try:
            for mode in ("off", "steps"):
                os.environ["NECTERE_FARI_UI"] = mode
                shutil.copytree(tmp / "seed", tmp / mode)
                servers[mode] = start_dag_runner(binary, tmp / ("home-" + mode), tmp / mode, plugin)
            for i in range(pairs):
                for mode in (["steps", "off"] if i % 2 else ["off", "steps"]):
                    url = (f"http://127.0.0.1:{servers[mode][1]}/?view=aux&token={TOKEN}"
                           f"&swarm={seed['flagship_swarm_id']}")
                    profile = tmp / f"{mode}-{i}"
                    profile.mkdir()
                    cmd = [browser, "--headless=new", "--no-first-run", "--no-default-browser-check",
                           "--disable-extensions", "--remote-debugging-port=0",
                           f"--user-data-dir={profile}", "--window-size=1280,900", "about:blank"]
                    chrome = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                              start_new_session=True)
                    try:
                        async with CDPClient(wait_for_devtools_ws(profile)) as cdp:
                            results.append(await sample(cdp, url, mode))
                    finally:
                        terminate_group(chrome)
        finally:
            for runner, _ in servers.values():
                terminate_group(runner)
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--chrome", default=os.environ.get("NECTERE_TEST_CHROME", "chromium"))
    parser.add_argument("--pairs", type=int, default=7)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.pairs < 1:
        parser.error("at least one pair required")
    runs = asyncio.run(run(args.chrome, args.pairs))
    if args.output:
        args.output.write_text(json.dumps(runs, indent=2) + "\n")
    for mode in ("off", "steps"):
        rows = [r for r in runs if r["mode"] == mode]
        for section, keys in (("active", ["usedSize", "nodes", "jsEventListeners"]),
                              ("micro", ["changedMs", "unchangedMs", "layoutMs"])):
            print(mode, section, {k: median(r[section][k] for r in rows) for k in keys})
