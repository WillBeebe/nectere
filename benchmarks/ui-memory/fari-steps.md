# Dashboard progress strip comparison

Use the same Nectere executable and the same synthetic swarm for both renderers. The five Fari controls are active in both cases. `off` restores the original task strip. `steps` uses the Fari task component and state machine.

Run from the repository root with Go, Chromium and Python with `websockets` installed. The example uses `uv` to supply the Python dependency.

```sh
NECTERE_TEST_CHROME=/path/to/chromium uv run --with websockets python -B benchmarks/ui-memory/fari_steps.py --pairs 7 --output /tmp/fari-steps.json
```

Each pair runs in fresh browser profiles and alternates order. The seed has 96 tasks grouped into 64 buttons. The benchmark waits for the swarm, chooses Hatch, checks the loaded assets and button count, forces garbage collection twice, and measures the browser target with Chrome DevTools Protocol. A synchronous probe toggles one status, then repeats the same model. It flushes pending frames and records DOM changes. The layout measurement also reads the strip width after each change.

## Local run on 18 December 2026

Medians of seven pairs on one Mac in headless Chrome. Timings include the dashboard's grouping and rendering work. The layout row includes a forced layout read. It excludes paint, network time and the wait for the next animation frame.

| Metric | Original strip | Fari strip |
|---|---:|---:|
| Active JS heap after GC | 4,363,468 B | 4,613,912 B |
| DOM nodes in target | 1,863 | 1,869 |
| Event listeners in target | 212 | 216 |
| Original buttons kept on one change | 0 / 64 | 64 / 64 |
| DOM mutations for unchanged input | 0 | 0 |
| Changed input | 0.064 ms | 0.159 ms |
| Unchanged input | 0.016 ms | 0.098 ms |
| Changed input with layout read | 0.254 ms | 0.167 ms |

The Fari strip used about 245 KiB more JS heap. Validation and projection increased scripting time. Reusing every button reduced the time measured with layout in this run. Each changed Fari frame wrote three attributes. The shared bundle transferred 13,501 compressed bytes and the extra Fari strip plan transferred 882 compressed bytes. These measurements cover one style and workload. JS heap excludes other browser memory such as native DOM storage and GPU resources.
