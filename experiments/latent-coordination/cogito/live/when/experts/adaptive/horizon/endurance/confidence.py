"""Post-hoc check. Could timing alone explain the apparent win from rechecking?"""
from controller import CAPS, FIRST, LAST
from evaluate import evaluate_routes, frozen
from panel import at, dump, load, paired
from verify_traces import verify


def rank(rows,j):
    return sorted(rows, key=lambda r:max(at(r["x"],j)["p"]))


def run():
    frozen()
    verify()
    rows = paired("test")
    out = {}
    for tag,record in load("routing.json")["secondary"].items():
        n = record["calls"]
        results = {}
        picked = {}
        for j in range(FIRST,LAST+1):
            # Compare single decisions at ALL milestones with the same total number of calls.
            lowest = {r["i"] for r in rank(rows,j)[:n]}
            results[CAPS[j]] = {
                mode:evaluate_routes(rows,[(j,True) if r["i"] in lowest else (end,False)
                                          for r in rows])
                for mode,end in (("wait",LAST),("stop",j))
            }
            # Also match the actual call counts at each milestone. No forced early finishes.
            eligible = [r for r in rows if r["i"] not in picked
                        and (j==FIRST or at(r["x"],j-1)["active"])]
            q = record["calls_by_cap"].get(str(CAPS[j]),0)
            assert len(eligible) >= q
            picked.update((r["i"],j) for r in rank(eligible,j)[:q])
        routes = [(picked[i],True) if i in picked else (LAST,False) for i in range(len(rows))]
        same = evaluate_routes(rows,routes)
        assert same["calls"]==n and {str(k):v for k,v in same["calls_by_cap"].items()}==record["calls_by_cap"]
        out[tag] = dict(quota=n, single=results, matched=same)
        print(tag, n, "matched", same["correct"],same["weighted"])
        for cap,p in results.items():
            print(cap,[(k,v["correct"],v["weighted"]) for k,v in p.items()])
    dump("confidence.json",out)


if __name__=="__main__":
    run()
