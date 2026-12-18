"""Portable inference for the four-checkpoint controller, plus a causal replay audit."""
from collections import Counter
from gate import features
from horizon_data import PREMIUM, answer, at, cases, observe, read, save
from paired_metrics import cluster_ci


def decision(checkpoint, cap, obs):
    """Consume only the current 8B observation. Return finish, continue or ask."""
    if not obs["active"] and cap>256:
        return "finish"
    m=checkpoint["models"][str(cap)]
    window={k:obs[k][-3:] for k in ("p","rep","opened")}
    window.update(active=obs["active"],deep=obs["deep"],used=obs["used"]*256/cap)
    x=features(window,True)
    v=list(m["bias"])
    for f,mu,sd,w in zip(x,m["mean"],m["scale"],m["w"],strict=True):
        z=max(-4,min(4,(f-mu)/sd))
        for j,value in enumerate(w):v[j]+=z*value
    price,fee=checkpoint["prices"]
    values=[0.,v[0]-price*max(v[2],0) if obs["active"] else -100.,
            v[1]-price*max(v[3],0)-fee]
    return ("finish","continue","ask")[answer(values)]


def dispatch(checkpoint,read_prefix):
    """The callback supplies observations one at a time and can stop at EOS."""
    for cap in (256,512,1024,2048):
        obs=read_prefix(cap)
        action=decision(checkpoint,cap,obs)
        if action!="continue":return action,cap,obs["used"]
    return "continue",4096,None


def audit():
    model=read("rolling_weights.json")
    rows=cases("b")
    actual=Counter()
    diff8=[]
    diff14=[]
    for row in rows:
        a,cap,spent=dispatch(model,lambda c:observe(row["x"],row["mode"],c))
        small,peer=row["hits"][1:]
        if a=="continue":spent=row["x"]["n"]
        right=peer if a=="ask" else int(answer(at(row["x"],cap))==row["target"])
        actual["correct"]+=right
        actual["tokens8"]+=spent
        actual["tokens14"]+=row["y"]["n"] if a=="ask" else 0
        actual["calls"]+=a=="ask"
        actual["peer_only_found"]+=a=="ask" and row["truth"]=="peer"
        actual["asked_while_wrong"]+=a=="ask" and answer(at(row["x"],cap))!=row["target"]
        actual["fixed_vs_full8"]+=right>small
        actual["lost_vs_full8"]+=right<small
        actual["early_losses"]+=a=="finish" and right<small
        diff8.append((row["stem"],right-small))
        diff14.append((row["stem"],right-peer))
    actual["weighted_tokens"]=actual["tokens8"]+PREMIUM*actual["tokens14"]
    saved=read("rolling.json")["all"]["recheck"]
    for k in ("calls","correct","tokens8","tokens14","weighted_tokens"):
        assert actual[k]==saved[k]
    out=dict(observed=actual,minus_full8=cluster_ci(diff8),minus_full14=cluster_ci(diff14))
    save("recheck.json",out)
    print(out)


if __name__=="__main__":audit()
