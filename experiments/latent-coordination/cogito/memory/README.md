# What does a returning agent need to read?

[Elora results · Full 14B context versus an 8B reader with FARI memory](elora/README.md) · [Original million-token plan](ELORA.md)

An agent sharing a local database can look up one known key immediately. On the M4 with one million facts, the median indexed read was **5.125 µs** for the current fact and its four outgoing IDs. A reader that needed its own complete durable copy took **412.5 ms**. A returning reader with 90% current records took **283.0 ms** to merge the 100,000 changes.

## [Measured results](results.json)

Each lookup column gives median / p95 elapsed microseconds per request. Fresh and resume are single elapsed observations in milliseconds, including the local transaction commit.

| Current facts | Known key, µs | One hop, µs | Three hops, µs | Fresh, ms | Resume, ms |
|---:|---:|---:|---:|---:|---:|
| 1,000 | 2.750 / 2.916 | 8.208 / 8.500 | 108.167 / 114.583 | 0.457 | 0.442 |
| 100,000 | 3.875 / 4.708 | 9.667 / 11.041 | 118.000 / 121.042 | 46.192 | 35.533 |
| 1,000,000 | 5.125 / 6.000 | 13.291 / 15.584 | 126.541 / 135.292 | 412.500 | 282.974 |

- The [diagnostic](bench.py) creates temporary SQLite databases. Two local writer connections alternate committed batches. Each fact has an integer key, revision, author, short synthetic text and four outbound IDs. Each writer initially owns half the rows. The other writer then updates every tenth row in that half, changing the payload and edges. SQLite serializes commits on one host.
- The known-key query performs two primary-key lookups to find the current revision and its contents. One hop also fetches the four referenced records. Three hops loaded about 83 distinct rows on average at one million keys. Each request uses a single consistent read transaction with Python traversal and deduplication. The graph is synthetic and relatively local. Degree, locality and the number of distinct rows visited can matter more than record count.
- The run used 64 warmups and 2,000 seeded random lookups per size, then 64 warmups and 500 requests per traversal depth. SQLite and filesystem caches could retain previous pages. No OS cache flush occurred. The fresh timings mean empty local reader state, not cold disks. They exclude schema creation, opening connections and the independent verification pass.
- Each reader attaches the local source read-only. A fresh reader selects the current heads. A returning reader selects ordered events above its saved sequence through the snapshot watermark. Both atomically commit the rows and watermark to their own WAL database with synchronous FULL. At one million records the source occupied 89.8 MB including history, with 70.6 MB for the fresh materialized copy. Ten times fewer rows translated into a 1.46× time advantage in this sample. Scattered replacements can touch most cache pages.
- For each size both replicas matched every current key, revision, author, payload and edge after synchronization. The [tests](test_bench.py) interrupt a pull before cursor advancement and reopen the reader. Two revisions of one key are replayed in order. Another update committed during replay is caught on the next pull. A final pull applies zero changes. This tests transaction rollback and reopening, without simulating a power failure.

This is an isolated SQLite prototype. A reader learns a change here by getting a revised record into its cache. Neural understanding, weight updates, embedding search, signed evidence, permissions, deletion, replication across hosts, contention and production Nectere scheduling are outside the measurement. The prototype assumes one stable database identity, retained history, and a single ordered log. A federated reader would need verified per-source progress, conflict handling and a way to rebuild after truncation.

## Repeat locally

Run from this directory with Python 3 and standard-library SQLite. The databases are disposable and the benchmark prints JSON to stdout.

```sh
python3 -B -m unittest -v test_bench.py
python3 -B bench.py
```
