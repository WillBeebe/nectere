"""Held-out, paired graph questions. No model or training dependencies."""
from random import Random

SEED = 0xE27B062D
HOPS = (1, 2, 3, 5)
WORLDS = 64
RELATIONS = {
    "project": ("builds_with", "deploys_with", "inherits", "imports", "tests",
                "monitors", "mirrors", "replaces"),
    "people": ("lab_partner", "travel_partner", "debate_partner", "coauthor",
               "practice_partner", "study_partner", "review_partner", "shift_partner"),
}
WIDTH = 8


def _routes(rng, domain):
    """A directed ring per project role, a fresh perfect pairing per people role."""
    maps = []
    while len(maps) < len(RELATIONS[domain]):
        order = rng.sample(range(WIDTH), WIDTH)
        links = [None] * WIDTH
        for i, src in enumerate(order):
            links[src] = order[(i + 1) % WIDTH] if domain == "project" else order[i ^ 1]
        if links not in maps:
            maps.append(links)
    return maps


def _ids(rng, used, count):
    # A single-bit neighbor of every ID is also present in the same namespace.
    ids = []
    while len(ids) < count:
        a = rng.randrange(1 << 16)
        b = a ^ (1 << rng.randrange(16))
        if a not in used and b not in used:
            ids.extend((a, b))
            used.update((a, b))
    return ids


def _outsider(rng, used, value):
    for bit in rng.sample(range(16), 16):
        candidate = value ^ (1 << bit)
        if candidate not in used:
            return candidate
    raise AssertionError("No near neighbor left")


def _world(rng, domain, hops, index):
    # Construct a composition whose order and one-bit relation substitution
    # both matter. The construction uses abstract indices before assigning IDs.
    while True:
        links = _routes(rng, domain)
        start = rng.randrange(WIDTH)
        path = rng.sample(range(WIDTH), hops)
        pivot = rng.randrange(hops)
        alternative = path.copy()
        alternative[pivot] ^= 1
        trace = [start]
        for rel in path:
            trace.append(links[rel][trace[-1]])
        if links[alternative[pivot]][trace[pivot]] == trace[pivot + 1]:
            continue
        reverse = start
        for rel in reversed(path):
            reverse = links[rel][reverse]
        if hops == 1 or reverse != trace[-1]:
            break

    used = set()
    nodes = _ids(rng, used, WIDTH)
    roles = _ids(rng, used, WIDTH)
    key = nodes[start]
    query = [roles[r] for r in path]
    rows = [(roles[r], nodes[k], nodes[v]) for r, targets in enumerate(links)
            for k, v in enumerate(targets)]
    rng.shuffle(rows)
    variants = {"base": (rows, key, query)}
    shuffled = rows.copy()
    rng.shuffle(shuffled)
    variants["shuffled"] = (shuffled, key, query)

    # One bijection across both namespaces, no shared IDs with the source.
    fresh = rng.sample([v for v in range(65536) if v not in used], len(used))
    rename = dict(zip(nodes + roles, fresh))
    variants["renamed"] = ([(rename[r], rename[k], rename[v]) for r, k, v in rows],
                           rename[key], [rename[r] for r in query])

    # Alias the two namespaces. Every relation is now also a key, and 0 and
    # 65535 are legal IDs. Alternate which is the requested starting key.
    alias = nodes.copy()
    alias[start], alias[start ^ 1] = (0, 65535) if index % 2 == 0 else (65535, 0)
    for i in range(WIDTH):
        if i not in (start, start ^ 1) and alias[i] in (0, 65535):
            alias[i] = fresh[i]
    rekey = dict(zip(nodes, alias))
    retype = {roles[i]: alias[i ^ start ^ path[0]] for i in range(WIDTH)}
    variants["alias"] = ([(retype[r], rekey[k], rekey[v]) for r, k, v in rows],
                         rekey[key], [retype[r] for r in query])

    variants["key"] = (rows, nodes[start ^ 1], query)
    variants["relation"] = (rows, key, [roles[r] for r in alternative])
    if hops == 1:
        variants["unknown"] = (rows, key, [_outsider(rng, used, query[0])])
    else:
        variants["reverse"] = (rows, key, query[::-1])

    # These interventions preserve table length and row order. Each changes
    # exactly one cell. Missing edges still have lookalikes in both columns.
    def replace(step, column, value):
        edited = rows.copy()
        r, k, v = query[step], nodes[trace[step]], nodes[trace[step + 1]]
        location = rows.index((r, k, v))
        row = [r, k, v]
        row[column] = value
        edited[location] = tuple(row)
        return edited, key, query

    variants["edit"] = replace(pivot, 2, nodes[trace[pivot + 1] ^ 1])
    variants["missing_start"] = replace(0, 1, _outsider(rng, used, key))
    variants["missing_end"] = replace(hops - 1, 0, _outsider(rng, used, query[-1]))
    return variants


def oracle(rows, key, path):
    edges = {(relation, source): target for relation, source, target in rows}
    if len(edges) != len(rows):
        raise ValueError("duplicate relation and key")
    for relation in path:
        key = edges.get((relation, key))
        if key is None:
            break
    return key


def cases():
    """Contiguous groups of 64. Ordinals pair variants within a domain and depth."""
    rng = Random(SEED)
    for domain in RELATIONS:
        for hops in HOPS:
            worlds = [_world(rng, domain, hops, i) for i in range(WORLDS)]
            for variant in worlds[0]:
                for world in worlds:
                    rows, key, path = world[variant]
                    yield {
                        "domain": domain, "kind": f"h{hops}_{variant}",
                        "rows": rows.copy(), "key": key, "path": path.copy(),
                        "expected": oracle(rows, key, path),
                    }
