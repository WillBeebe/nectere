"""Standard-library policy for snapshots taken at token 256."""
import math
from horizon_data import PREMIUM, answer


def stats(p):
    a,b,c,_=sorted(p,reverse=True)
    return [a,a-b,c,-sum(x*math.log(max(x,1e-8)) for x in p)/math.log(4)]


def change(a,b):
    return [float(answer(a)!=answer(b)),max(b)-max(a),
            b[answer(b)]-a[answer(b)],sum(abs(x-y) for x,y in zip(a,b))*.5]


def features(obs,history):
    a,b,c=obs["p"]
    now=[float(obs["deep"]),float(obs["active"]),obs["used"]/256,obs["opened"][-1]]+stats(c)
    extra=stats(a)+stats(b)+change(a,b)+change(b,c)+change(a,c)+obs["rep"]+obs["opened"][:2]
    return now+(extra if history else [0.]*len(extra))


def affine(x,matrix,bias):
    return [sum(u*v for u,v in zip(row,x,strict=True))+b for row,b in zip(matrix,bias,strict=True)]


def predict(obs,model):
    raw=features(obs,model["history"])
    x=[max(-4,min(4,(v-m)/s)) for v,m,s in zip(raw,model["means"],model["scales"],strict=True)]
    p=[0.]*8
    estimates=[0.,0.]
    for a,b,w,c in model["nets"]:
        hidden=[math.tanh(z) for z in affine(x,a,b)]
        pred=affine(hidden,w,c)
        peak=max(pred[:8])
        ex=[math.exp(z-peak) for z in pred[:8]]
        den=sum(ex)
        for j,v in enumerate(ex):p[j]+=v/den
        for j in range(2):estimates[j]+=pred[j+8]
    m=len(model["nets"])
    p=[v/m for v in p]
    local,peer=[max(0,min(4096,1024*v/m)) for v in estimates]
    # Index = 4 * correct_now + 2 * correct_after_more + correct_if_referred.
    hit=[sum(v for j,v in enumerate(p) if j & mask) for mask in (4,2,1)]
    return dict(classes=[sum(p[4:]),p[2]+p[3],p[1],p[0]],gain=[hit[1]-hit[0],hit[2]-hit[0]],
                remaining=[local,peer],active=obs["active"])


def scores(out,token_price,call_price):
    cost8,cost14=out["remaining"]
    local=out["gain"][0]-token_price*cost8/1024 if out["active"] else -10000.
    peer=out["gain"][1]-token_price*PREMIUM*cost14/1024-call_price
    return [local,peer]


def choose(out,model):
    return answer([0.]+scores(out,*model["prices"]))
