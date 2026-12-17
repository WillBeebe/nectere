# UI Memory 100x Headless Chromium Benchmark

Compared `origin/main` (`1fd54702`) vs `perf/ui-memory-100x` on an identical seeded SQLite swarm dataset (96 tasks, 82 members, 200 board posts, 80 blackboard entries, 24 extra swarms).

## Phase: `active`

| Metric | origin/main (`1fd54702`) | perf/ui-memory-100x |
|---|---:|---:|
| JS Heap Used (MiB) | 3.972 | 3.488 |
| JS Heap Total (MiB) | 4.75 | 4.25 |
| CDP DOM Nodes | 4397 | 1359 |
| SVG `.g-node` Count | 42 | 1 |
| SVG `.g-edge` Count | 103 | 0 |
| Active Canvases / Total | 1/1 | 2/2 |
| Canvas Backing Pixels | 399616 | 1177116 |
| Network Transfer (Bytes) | 414952 | 364265 |
| Decoded Resource (Bytes) | 1829429 | 1470219 |
| Cached Active Swarms | 1 | 1 |

## Phase: `post_scroll`

| Metric | origin/main (`1fd54702`) | perf/ui-memory-100x |
|---|---:|---:|
| JS Heap Used (MiB) | 4.29 | 3.934 |
| JS Heap Total (MiB) | 5.0 | 4.5 |
| CDP DOM Nodes | 6788 | 2230 |
| SVG `.g-node` Count | 42 | 1 |
| SVG `.g-edge` Count | 103 | 0 |
| Active Canvases / Total | 0/1 | 1/2 |
| Canvas Backing Pixels | 0 | 777500 |
| Network Transfer (Bytes) | 415552 | 364265 |
| Decoded Resource (Bytes) | 1829429 | 1470219 |
| Cached Active Swarms | 1 | 1 |

## Phase: `post_occlusion`

| Metric | origin/main (`1fd54702`) | perf/ui-memory-100x |
|---|---:|---:|
| JS Heap Used (MiB) | 4.385 | 3.956 |
| JS Heap Total (MiB) | 5.0 | 4.5 |
| CDP DOM Nodes | 4977 | 1340 |
| SVG `.g-node` Count | 42 | 0 |
| SVG `.g-edge` Count | 103 | 0 |
| Active Canvases / Total | 1/1 | 0/2 |
| Canvas Backing Pixels | 399616 | 0 |
| Network Transfer (Bytes) | 415852 | 364265 |
| Decoded Resource (Bytes) | 1829429 | 1470219 |
| Cached Active Swarms | 1 | 1 |
