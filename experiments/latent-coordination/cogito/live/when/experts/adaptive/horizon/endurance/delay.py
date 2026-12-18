"""Secondary analysis. Defer the same fixed-quota ranking to a later milestone."""
from controller import CAPS, FIRST, LAST, choice, predict
from evaluate import evaluate_routes, frozen
from panel import at, dump, load, paired
from verify_traces import verify


def delayed(rows, policy, j):
    def score(r):
        # Bank the last forecast at an earlier EOS. No new 8B state after EOS.
        c = r["x"]["checks"][:j+1]
        pred = predict(c, max(FIRST,len(c)-1),policy)
        return pred[1]-pred[0]
    order = sorted(range(len(rows)),key=lambda i:-score(rows[i]))
    calls = set(order[:len(rows)//4])
    routes = [(j, True) if i in calls else (LAST,False) for i in range(len(rows))]
    return evaluate_routes(rows,routes)


def plateau(rows, j):
    # Descriptive only. The answer key identifies these repeated mistakes in hindsight.
    selected = [r for r in rows if at(r["x"],j)["active"] and
                choice(at(r["x"],j-1)) == choice(at(r["x"],j)) != r["key"]]
    return dict(active_same_wrong=[r["i"] for r in selected],
                recover=[r["i"] for r in selected if r["local"]],
                only14=[r["i"] for r in selected if not r["local"] and r["peer"]])


def run():
    verify()
    w = frozen()
    rows = paired("test")
    policies = w["policies"]
    out = {}
    for j in range(FIRST,LAST+1):
        v = {name:delayed(rows,p,j) for name,p in policies.items()}
        v["plateau"] = plateau(rows,j) if j<LAST else None
        out[CAPS[j]] = v
    for name in policies:
        assert out[CAPS[FIRST]][name]["gained"] == load("routing.json")["primary"][name]["gained"]
        assert out[CAPS[FIRST]][name]["lost"] == load("routing.json")["primary"][name]["lost"]
    dump("delay.json",out)
    for cap,v in out.items():
        print(cap, *(f"{p} {v[p]['correct']} right for {v[p]['weighted']} weighted" for p in policies),
              {k:len(a) for k,a in (v["plateau"] or {}).items()})


if __name__=="__main__":
    run()
