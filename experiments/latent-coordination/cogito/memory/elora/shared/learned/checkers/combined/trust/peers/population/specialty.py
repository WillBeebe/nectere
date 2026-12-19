"""Describe frozen teacher nominations. Run from the directory containing ranking/."""
import json
import math
from pathlib import Path
from statistics import fmean


ROOT = Path("ranking")
HEADS, GROUPS, WIDTH = 1000, 24, 20
# Readable coordinates of population.go:forecast. Undo two scale factors.
FEATURES = {
    2: ("opponent has a capture", 1),
    5: ("predicted opponent promotion probability", 1),
    6: ("predicted chance of a capture on our next turn", 1),
    7: ("predicted promotion probability on our next turn", 1),
    10: ("predicted chance of at most one move on our next turn", 1),
    12: ("forward rank after the first step", 5),
    14: ("first step to one rank short of promotion", 1),
    15: ("landing on a side edge", 1),
    16: ("landing in the central four by four", 1),
    17: ("friendly diagonal neighbors at destination", 2),
    18: ("landing piece vulnerable to immediate capture", 1),
}


def read(name):
    return json.loads((ROOT / (name + ".json")).read_bytes())


def panel(name):
    p = read(name)
    counts = p["N"]
    assert len(counts) == GROUPS and all(type(n) is int and n > 0 for n in counts)
    assert len(p["Global"]) == len(p["Edge"]) == HEADS
    for row, overall in zip(p["Edge"], p["Global"]):
        assert len(row) == GROUPS
        assert abs(sum(x*n for x, n in zip(row, counts))/sum(counts) - overall) < 1e-9
    assert all(abs(fmean(column)) < 1e-9 for column in zip(*p["Edge"]))
    return p


def roster(name):
    groups = read(name)
    assert len(groups) == GROUPS
    # Go encodes an empty nomination slice as null.
    groups = [[] if ids is None else ids for ids in groups]
    for ids in groups:
        assert len(ids) == len(set(ids))
        assert all(type(i) is int and 0 <= i < HEADS for i in ids)
    return groups


def measure(p, groups):
    teachers, passing = set(), set()
    pairs = positive = both = covered = 0
    raw = adjusted = 0.
    for k, ids in enumerate(groups):
        if not ids:
            continue
        n = p["N"][k]
        covered += n
        teachers.update(ids)
        pairs += len(ids)
        for i in ids:
            edge = p["Edge"][i][k]
            residual = edge - p["Global"][i]
            raw += n * edge / len(ids)
            adjusted += n * residual / len(ids)
            positive += edge > 0
            if edge > 0 and residual > 0:
                both += 1
                passing.add(i)
    assert covered > 0
    return dict(teachers=len(teachers), pairs=pairs, covered_probes=covered,
                positive_raw_pairs=positive, positive_both_pairs=both,
                positive_both_fraction=both/pairs, teachers_with_positive_both=len(passing),
                raw_edge=raw/covered, adjusted_edge=adjusted/covered)


def examples(dictionary, discover, groups):
    # Prefer common situations. Use no audit performance for this choice.
    chosen, used = [], set()
    for k in sorted(range(GROUPS), key=lambda k: -discover["N"][k]):
        center = dictionary["Centers"][k]
        mean, scale = dictionary["Mean"], dictionary["Scale"]
        assert len(mean) == len(scale) == len(center) == WIDTH
        def distance(j):
            return abs(center[j] - mean[j]) * scale[j]
        j = max(FEATURES, key=distance)
        if not groups[k] or j in used or not distance(j):
            continue
        used.add(j)
        feature, factor = FEATURES[j]
        chosen.append(dict(cluster=k, discovery_probes=discover["N"][k],
                           teachers=len(groups[k]), feature=feature,
                           cluster_mean_difference=center[j]*factor,
                           map_mean_difference=mean[j]*factor))
        if len(chosen) == 3:
            break
    return chosen


def main():
    selected, random = roster("teachers"), roster("random")
    counts = list(map(len, selected))
    assert counts == list(map(len, random))
    panels = {}
    for name in ("discover", "validate", "audit"):
        p = panel(name)
        a, b = measure(p, selected), measure(p, random)
        if name != "audit":
            assert a["positive_both_pairs"] == a["pairs"]
        panels[name] = dict(probes=sum(p["N"]), probes_by_cluster=p["N"],
                            selected=a, random=b, selected_minus_random={
                                key: a[key]-b[key] for key in ("raw_edge", "adjusted_edge")})
        if name == "discover":
            clusters = examples(read("dictionary"), p, selected)
    report = dict(
        heads=HEADS, pairs_by_cluster=counts,
        overlapping_pairs=sum(len(set(a).intersection(b)) for a, b in zip(selected, random)),
        panels=panels, examples=clusters,
        proxy="Signed agreement with randomized choices times the mover's reward "
              "(55% clipped material change over up to eight plies plus 45% game outcome). "
              "Values are in reward units. Game win rates are measured separately.",
        edges="Raw edge subtracts the cluster's population mean. Adjusted edge also subtracts "
              "the head's population-relative global edge on the same panel. Each covered "
              "cluster gets weight proportional to its probe count, split equally among its teachers.",
        replication="Only audit was held out from nomination. A teacher-cluster pair replicates "
                    "if both audit edges are positive. Counts are unweighted. Teachers share "
                    "probes and may appear in several clusters, so counts are descriptive.",
        examples_note="Common discovery clusters with distinct leading features under the map's "
                      "distance scaling. Differences are alternative minus fallback. Binary "
                      "features give differences in proportions. These describe situations only.")
    (ROOT / "summary.json").write_text(json.dumps(report, indent=2, allow_nan=False)+"\n")
    print(json.dumps(panels["audit"], indent=2))
    print(json.dumps(clusters, indent=2))


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    main()
