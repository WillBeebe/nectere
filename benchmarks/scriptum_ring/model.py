"""Deterministic placement and conflict model for the Scriptum v2 proposal.

Only slot counts and byte budgets are modeled. No network, signing or timers.
Run from the repository root with python3 benchmarks/scriptum_ring/model.py.
"""

import argparse
import hashlib
from collections import Counter
from dataclasses import dataclass
from itertools import combinations
from math import ceil


PARTITIONS = 4096
COPIES = 3
MIB = 1 << 20


def digest(key):
    return hashlib.sha256(key.encode("ascii")).digest()


def make_ring(nodes):
    """Fixture IDs are integers. Each host is a distinct failure domain."""
    if nodes < COPIES:
        raise ValueError("need three independent hosts")
    # Rendezvous ownership of fixed virtual partitions. Membership is pinned.
    primary = [
        max(range(nodes), key=lambda host: digest(f"owner/{slot}/{host}"))
        for slot in range(PARTITIONS)
    ]
    ring = []
    for slot in range(PARTITIONS):
        owners = []
        for offset in range(PARTITIONS):
            host = primary[(slot + offset) % PARTITIONS]
            if host not in owners:
                owners.append(host)
            if len(owners) == COPIES:
                break
        else:
            raise ValueError("insufficient independent owners")
        ring.append(tuple(owners))
    return ring


def placement(ring, writer):
    # All authors edit the same file in the same session.
    key = digest(f"stream/fari/session-1/{writer}")
    return ring[int.from_bytes(key[:2], "big") >> 4]


@dataclass(frozen=True)
class Load:
    nodes: int
    writers_per_host: int
    peak_streams: int
    peak_mib: float
    network_mib_s: float
    worst_pair_blocked: int


def estimate(nodes, writers, wire_bytes, seconds, burst_seconds, burst_rate):
    """One edit per writer per second, except during the embedded burst."""
    if min(writers, wire_bytes, seconds, burst_rate) < 1 or not 0 <= burst_seconds <= seconds:
        raise ValueError("invalid workload")
    ring = make_ring(nodes)
    stores = Counter()
    pairs = Counter()
    remote = 0
    for writer in range(writers):
        owners = placement(ring, writer)
        stores.update(owners)
        pairs.update(combinations(sorted(owners), 2))
        # Each ingress host sends directly to all three owners, skipping self.
        remote += COPIES - int(writer % nodes in owners)
    per_writer = seconds + burst_seconds * (burst_rate - 1)
    peak = max(stores.values())
    return Load(nodes, ceil(writers / nodes), peak, peak * per_writer * wire_bytes / MIB,
                remote * wire_bytes / MIB, max(pairs.values()))


def components(proposals):
    """Return connected conflict sets, including singleton clean edits.

    Fixture proposals have a unique ID and one validated half-open byte range.
    Even positions are gaps. Odd positions represent bytes.
    """
    intervals = []
    for identifier, start, end in proposals:
        if not 0 <= start <= end:
            raise ValueError("invalid byte interval")
        if start == end:
            lo = hi = 2 * start
        else:
            lo, hi = 2 * start + 1, 2 * end - 1
        intervals.append((lo, hi, identifier))
    groups = []
    right = -1
    for lo, hi, identifier in sorted(intervals):
        if lo > right:
            groups.append([])
        groups[-1].append(identifier)
        right = max(right, hi)
    return groups


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nodes", type=int, nargs="+", default=[10, 20, 50, 100])
    parser.add_argument("--writers", type=int, default=1000)
    parser.add_argument("--bytes", type=int, default=4096, dest="wire_bytes")
    parser.add_argument("--seconds", type=int, default=600)
    parser.add_argument("--burst-seconds", type=int, default=10)
    parser.add_argument("--burst-rate", type=int, default=5)
    args = parser.parse_args()
    if not all(3 <= n <= 100 for n in args.nodes) or args.writers > 4096:
        parser.error("use 3–100 hosts and at most 4096 writers")
    print("hosts  agents/host  max streams  max MiB  remote MiB/s  worst two down (streams blocked)")
    for n in args.nodes:
        try:
            row = estimate(n, args.writers, args.wire_bytes, args.seconds,
                           args.burst_seconds, args.burst_rate)
        except ValueError as exc:
            parser.error(str(exc))
        print(f"{n:5} {row.writers_per_host:12} {row.peak_streams:12} {row.peak_mib:8.1f}"
              f" {row.network_mib_s:13.2f} {row.worst_pair_blocked:12}")
    for label, hot in [("disjoint", 0), ("10% same gap", args.writers // 10),
                       ("all same gap", args.writers)]:
        groups = components((i, 0, 0) if i < hot else (i, i, i + 1) for i in range(args.writers))
        clean = sum(len(group) == 1 for group in groups)
        print(f"{label:14} clean {clean}, held {args.writers - clean}, disputes {len(groups) - clean}")


if __name__ == "__main__":
    main()
