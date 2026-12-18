"""Deploy either observation policy with the standard library. The caller supplies a problem type."""
import math

def state(obs,history):
    import math
    def stats(p):
        a,b,c,d=sorted(p,reverse=True)
        entropy=-sum(x*math.log(max(x,1e-9)) for x in p)/math.log(4)
        return [a,a-b,c,d,entropy]
    current=obs['p'][-1]
    f=[float(i==obs['kind']) for i in range(5)]+[obs['nt']/128,obs['used']/24]+stats(current)
    if not history:return f
    p0,p8,last=obs['p']
    def mark(p):return p.index(max(p))
    def change(a,b):
        return [float(mark(a)!=mark(b)),max(b)-max(a),b[mark(b)]-a[mark(b)],
                sum(abs(x-y) for x,y in zip(a,b))*.5]
    return f+stats(p0)+stats(p8)+change(p0,p8)+change(p8,last)+change(p0,last)

def gains(obs,model):
    raw=state(obs,model['history'])
    x=[min(5,max(-5,(f-m)/s)) for f,m,s in zip(raw,model['mean'],model['scale'],strict=True)]
    out=[0.,0.]
    for h,hb,w,b in model['nets']:
        a=[math.tanh(sum(i*j for i,j in zip(row,x))+bias) for row,bias in zip(h,hb)]
        for k in range(2):
            out[k]+=sum(i*j for i,j in zip(w[k],a))+b[k]
    return [round(v/len(model['nets']),7) for v in out]

def decide(scores,costs,used):
    v=[0,scores[0]-costs[0] if used==24 else -math.inf,scores[1]-costs[1]]
    return v.index(max(v))

def choose(obs,weights):
    scores=gains(obs,weights['history'])
    baseline=gains(obs,weights['snapshot'])
    return dict(score=scores,static=baseline,
            route=decide(scores,weights['history']['cost'],obs['used']),
            now=decide(baseline,weights['snapshot']['cost'],obs['used']))
