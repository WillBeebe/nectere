"""Offline generator checks, without inference, labels from the runner or saved answers.

Pass a measured row width in Qwen tokens. Width 13 is always checked too.
The printed controls quantify shortcuts on these fixtures. They do not rule
out every pattern an arbitrary model might exploit.
"""
import argparse
from collections import Counter, defaultdict
import json
import re

import world as spec

WINDOW = 40960
ROOMS = set(range(91001, 91008))
BANDS = ("oldest", "old", "middle", "recent")
KINDS = ("direct", "corrected", "two", "three", "deleted")
LETTERS = "ABCDEFGH"


def parse(edges):
    """Parse the actual English-arm log and reject invalid or hidden fields."""
    rows = []
    for line in spec.render(edges).splitlines():
        m = re.fullmatch(r"([1-8]\d{4}) -> (\d{5})", line)
        assert m, line
        a, b = map(int, m.groups())
        assert b == 0 or 10000 <= b < 90000 or b in ROOMS
        rows.append((a, b))
    assert rows == [tuple(e) for e in edges]
    return rows


def prompt(q):
    s = spec.suffix(q)
    root = int(re.search(r"package (\d{5}) now", s).group(1))
    pairs = re.findall(r"([A-H])=(\d{5})", s)
    assert "".join(k for k, _ in pairs) == LETTERS
    options = [int(value) for _, value in pairs]
    assert root == q["id"] and options == q["options"]
    assert set(options) == ROOMS | {0}
    # Band, kind and any optional experiment metadata cannot cue the reader.
    assert s == spec.suffix({"id":root, "options":options})
    return root, options


def path(state, root):
    """Follow at most three latest links. Missing and retracted edges are unknown."""
    chain = []
    node = root
    while node in state:
        assert len(chain) < 3 and node not in chain, (root, chain)
        chain.append(node)
        node = state[node]
    return (node if node in ROOMS else 0), chain


def reverse_room(events, root):
    """Independent backward scan from each source, regardless of path write order."""
    value = root
    for _ in range(3):
        value = next((b for a,b in reversed(events) if a == value), 0)
        if value in ROOMS or value == 0:
            return value
    raise AssertionError("path does not terminate within three links")


def evidence(q, graph, roots, seed):
    # Emulate the adapter with no access to the answer key. Inspect only the
    # rendered output to test if a reader could ignore the query altogether.
    wanted = {}
    for root in roots:
        for _ in range(3):
            if root not in graph:
                break
            dest = graph[root]
            wanted[root] = dest
            root = dest
    records = list(wanted.items())
    pairs = [tuple(e) for e in spec.present(q, records, seed)]
    assert spec.present(q, records, seed) == spec.present({"id":q["id"]}, records, seed)
    live = dict(pairs)
    assert len(live) == len(pairs) == 20
    assert all(graph[a] == b and b != 0 for a,b in pairs)
    starts = set(live) - set(live.values())
    paths = [path(live,a) for a in starts]
    assert all(v in ROOMS for v,_ in paths)
    assert Counter(len(p) for _,p in paths) == {1:5, 2:3, 3:3}
    assert len({k for _,p in paths for k in p}) == len(live)
    assert spec.SMALL >= len((spec.INTRO+spec.render(pairs)+spec.suffix(q)).encode())+1
    return pairs


def audit(width, overhead=None):
    assert spec.MAX == WINDOW and spec.SMALL == 2048 and 11 <= width <= 17
    assert overhead is None or 0 <= overhead < WINDOW-1
    seen, prompts = set(), set()
    strata, positions, marks, controls, changes = (Counter() for _ in range(5))
    by_length = defaultdict(Counter)
    by_band = defaultdict(list)
    for seed in spec.SEEDS:
        d = spec.world(seed, width)
        rows = parse(d["first"])
        more, updates = parse(d["more"]), parse(d["updates"])
        n = len(rows)
        assert 2*WINDOW <= n*width < 2*WINDOW+width
        assert 20*WINDOW <= (n+len(more))*width < 20*WINDOW+width
        revisions = defaultdict(list)
        for index,(src,dst) in enumerate(rows):
            revisions[src].append((index,dst))
        base = {k:v[-1][1] for k,v in revisions.items()}
        additions = dict(more)
        grown = base | additions
        changed = dict(updates)
        final = grown | changed
        compact = {k:v for k,v in final.items() if v}
        assert len(d["qs"]) == 40
        for q in d["qs"]:
            source, options = prompt(q)
            assert source not in seen and spec.suffix(q) not in prompts
            seen.add(source)
            prompts.add(spec.suffix(q))
            truth, chain = path(base, source)
            assert reverse_room(rows, source) == truth
            assert path(grown, source) == (truth,chain)
            assert set(chain).isdisjoint(additions)
            assert options.count(truth) == 1
            marks[LETTERS[options.index(truth)]] += 1
            controls["always_unknown"] += truth == 0
            controls["first_option"] += truth == options[0]
            kind, band = q["kind"], q["band"]
            assert kind in KINDS and band in BANDS
            strata[seed,kind,band] += 1
            assert len(chain) == {"two":2, "three":3}.get(kind,1)
            assert len(revisions[source]) == (2 if kind in ("deleted","corrected") else 1)
            assert all(len(revisions[node]) == 1 for node in chain[1:])
            assert (truth == 0) == (kind == "deleted")
            assert base[chain[-1]] == truth
            if kind in ("corrected","deleted"):
                before = revisions[source][0][1]
                assert before in ROOMS and before != truth
            # The latest supporting records fall in the stated quarter of the stream.
            indices = [revisions[node][-1][0] for node in chain]
            assert all(4*i//n == BANDS.index(band) for i in indices)
            by_band[band].extend(indices)
            # UTF-8 byte length bounds the actual token overhead from above.
            # Include the answer reservation and test both ends of that bound.
            bounds = (0,len((spec.INTRO+spec.suffix(q)).encode())) if overhead is None else (overhead,)
            visible = band in ("middle","recent")
            for extra in bounds:
                start = n - (WINDOW - 1 - extra)//width
                assert all((i>=start) == visible for node in chain for i,_ in revisions[node])
                assert reverse_room(rows[start:], source) == (truth if visible else 0)
            positions["visible" if visible else "expired"] += 1
            # Preserve one complete example of every task in the short raw suffix.
            short_visible = indices[0] >= n - (spec.SMALL-1)//width
            for extra in bounds:
                short_start = n - (spec.SMALL-1-extra)//width
                assert all((i>=short_start)==short_visible for i in indices)
            positions["short_visible"] += short_visible
            if not visible:
                controls["expired_unknown"] += truth == 0
            roots = spec.roots(q, rows, seed)
            assert roots == spec.roots({"id": source}, rows, seed)
            assert roots.count(source) == 1 and len(set(roots)) == len(roots)
            pairs = evidence(q,base,roots,seed)
            assert path(dict(pairs),source)[0] == truth
            by_length[len(pairs)]["missing" if not truth else "known"] += 1
            # Detect homogeneous decoys and terminal-position clues.
            endings = [v for _,v in pairs if v in ROOMS]
            if endings:
                controls["first_room_in_evidence"] += endings[0] == truth
                controls["last_room_in_evidence"] += endings[-1] == truth
            connected = set(dict(pairs)).intersection(v for _,v in pairs)
            if kind in ("two","three"):
                controls["multihop_cases"] += 1
                controls["single_multihop_chain"] += len(connected) == len(chain)-1
            # Recompute terminal room after all changes, including filler churn.
            after = path(final,source)[0]
            assert after == path(compact,source)[0]
            if source in changed:
                assert changed[source] == after
            else:
                assert after == truth
            state = ("unchanged" if truth == after else "deleted" if after == 0
                     else "reintroduced" if truth == 0 else "moved")
            changes[state] += 1
            extended = evidence(q,grown,roots,seed)
            edited = evidence(q,final,roots,seed)
            pruned = evidence(q,compact,roots,seed)
            assert extended == pairs and edited == pruned
            assert path(dict(edited),source)[0] == after
    assert all(strata[seed,k,b] == 2 for seed in spec.SEEDS for k in KINDS for b in BANDS)
    assert all(changes[k] for k in ("deleted","reintroduced","moved","unchanged"))
    assert positions["short_visible"] == len(spec.SEEDS)*len(KINDS)
    assert set(marks) == set(LETTERS)
    assert controls["single_multihop_chain"] == 0
    return dict(width=width, prompts=len(prompts), marks=marks, visibility=positions,
                initial_row_range={k:[min(v),max(v)] for k,v in by_band.items()},
                controls=controls, evidence_lengths=by_length, changes=changes)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("row_width", type=int, nargs="?")
    parser.add_argument("--width",type=int)
    parser.add_argument("--overhead",type=int,help="Measured intro plus suffix tokens, before answer slot")
    args = parser.parse_args()
    for w in sorted({13, args.width or args.row_width or 13}):
        print(json.dumps(audit(w,args.overhead), sort_keys=True))
