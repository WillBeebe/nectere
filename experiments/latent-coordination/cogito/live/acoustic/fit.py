"""CPU pilot on in-memory causal acoustic frames. Fit once, threshold on calibration only."""
import hashlib
import json
from pathlib import Path
import statistics
import sys
import time
import wave

import torch
from torch.nn import functional as F
from acoustic import Listener, Stream, HOP, RATE
from corpus import ACTS

SEED, EPOCHS, BATCH = 87153, 23, 32
HERE = Path(__file__).resolve().parent


def read(path):
    with wave.open(str(path)) as w:
        assert (w.getnchannels(), w.getsampwidth(), w.getframerate()) == (1, 2, RATE)
        wav = torch.frombuffer(bytearray(w.readframes(w.getnframes())), dtype=torch.int16)
    return wav.float() / 32768


def load(folder, rows, split, net):
    subset = [r for r in rows if r['split'] == split]
    features = [net.frames(read(folder / r['file'])) for r in subset]
    vectors = torch.nn.utils.rnn.pad_sequence(features, batch_first=True)
    return (vectors, torch.tensor([len(f) for f in features]),
            torch.tensor([ACTS.index(r['act']) for r in subset]), subset)


def train(net, training):
    net.train()
    x, lengths, labels, _ = training
    opt = torch.optim.AdamW(net.parameters(), lr=.0025)
    sched = torch.optim.lr_scheduler.CosineAnnealingLR(opt, T_max=EPOCHS)
    curve = []
    for epoch in range(EPOCHS):
        tot, seen = 0., 0
        for idx in torch.randperm(len(labels)).split(BATCH):
            n = lengths[idx]
            f = x[idx, :int(n.max())].clone()
            # A per-utterance gain offset, smooth spectral tilt and local noise.
            f += torch.randn(len(idx),1,1)*.08
            f += torch.randn(len(idx),1,1)*torch.linspace(-.16,.16,x.size(-1))
            f += torch.randn_like(f)*.04
            for i,start in enumerate(torch.randint(0,x.size(-1)-3,(len(idx),))):
                f[i,:,start:start+3] = 0
            logits = net(f)
            sequence = torch.arange(f.size(1))[None, :]
            # Only acquired windows from the last 45 percent receive supervision.
            active = (sequence >= (n[:,None]*.55).long()) & (sequence < n[:,None])
            losses = F.cross_entropy(logits.transpose(1,2), labels[idx,None].expand_as(active), reduction='none')
            loss = ((losses * active).sum(1)/active.sum(1)).mean()
            opt.zero_grad()
            loss.backward()
            torch.nn.utils.clip_grad_norm_(net.parameters(), 2.)
            opt.step()
            tot += float(loss.detach())*len(idx)
            seen += len(idx)
        sched.step()
        curve.append(round(tot/seen,5))
        if epoch in (0,4,9,14,19,EPOCHS-1):
            print('epoch', epoch+1, 'loss', curve[-1], flush=True)
    net.eval()
    return curve


@torch.inference_mode()
def posterior(net, data):
    return torch.cat([net(part).softmax(-1) for part in data[0].split(BATCH)])


def prediction(p, threshold):
    conf, pick = p.max(1)
    return torch.where(conf >= threshold, pick, 6)


def grade(p, y, threshold):
    pick = prediction(p, threshold)
    known = y < 6
    correct = pick == y
    opened = pick < 6
    forced = p[:, :6].argmax(1)
    return dict(known=int(known.sum()), forced_hits=int(((forced==y)&known).sum()),
                known_correct=int((correct&known).sum()), known_answered=int((known&opened).sum()),
                unknown=int((~known).sum()), unknown_accepted=int((~known&opened).sum()))


def calibrate(probs, data):
    _, lengths, y, _ = data
    final = probs[torch.arange(len(y)), lengths-1]
    def score(t):
        g = grade(final,y,t)
        return g['known_correct']/g['known'] - g['unknown_accepted']/g['unknown']
    # Weight correct known decisions and correct rejections equally.
    return max((i/100 for i in range(101)), key=score)


def report(net, data, threshold):
    _, lengths, y, rows = data
    probs = posterior(net,data)
    final = probs[torch.arange(len(y)), lengths-1]
    pick = prediction(final,threshold)
    out = dict(final=grade(final,y,threshold),prefix={}, voices={})
    for ms in (200,400,600,800,1000,1200,1600):
        frames = ms//20
        # A completed clip holds its last prediction. Also measure the still-open subset.
        limited = probs[torch.arange(len(y)),lengths.clamp(max=frames)-1]
        live = lengths > frames
        out['prefix'][ms] = {'all':grade(limited,y,threshold), 'still_open':grade(limited[live], y[live], threshold)}
    for voice in sorted({r['voice'] for r in rows}):
        v = torch.tensor([r['voice']==voice for r in rows])
        out['voices'][voice] = grade(final[v],y[v],threshold)
    out['confusion'] = torch.bincount(y*7+pick,minlength=49).reshape(7,7).tolist()
    out['duration_median_ms'] = int(lengths.median()*20)
    if rows[0]['split']=='test':
        for key,lo,hi in [('similar_wording',0,4),('changed_wording',4,6)]:
            mask=torch.tensor([lo<=r['item']<hi and r['act']!='other' for r in rows])
            out[key]=grade(final[mask], y[mask], threshold)
        out['unknown_accepted_phrases'] = {txt: sum(bool(pick[i]<6) for i,r in enumerate(rows) if r['text']==txt)
            for txt in sorted({r['text'] for r in rows if r['act']=='other'})}
    return out


@torch.inference_mode()
def stream_check(folder, net, data):
    rows = data[-1]
    elapsed, max_err, changes = [], 0., 0
    for row in rows[::7]:
        x = read(folder/row['file'])
        expected = net(net.frames(x)[None])[0].softmax(-1)
        listener = Stream(net)
        actual = []
        for chunk in x.unfold(0,HOP,HOP):
            start = time.perf_counter_ns()
            p = listener.advance(chunk)
            elapsed.append((time.perf_counter_ns()-start)/1000)
            actual.append(p)
        actual = torch.stack(actual)
        max_err = max(max_err,float((expected-actual).abs().max()))
        changes += int((expected.argmax(-1)!=actual.argmax(-1)).sum())
    assert max_err < 0.0001 and changes == 0
    times = sorted(elapsed)
    return dict(clips=len(rows[::7]),updates=len(times),ms_per_packet=20,
                max_probability_diff=max_err,argmax_changes=changes,
                median_us=round(statistics.median(times),2),p95_us=round(times[int(.95*len(times))],2))


def run(folder):
    torch.manual_seed(SEED)
    torch.set_num_threads(2)
    torch.set_num_interop_threads(1)
    rows=json.loads((folder/'clips.json').read_text())
    net=Listener()
    training=load(folder,rows,'train',net)
    start=time.perf_counter()
    curve=train(net,training)
    seconds=round(time.perf_counter()-start,3)
    dev=load(folder,rows,'dev',net)
    threshold=calibrate(posterior(net,dev),dev)
    save=HERE/'listener.pt'
    torch.save(dict(state=net.state_dict(),threshold=threshold,acts=ACTS),save)
    frozen=torch.load(save,map_location='cpu',weights_only=True)
    net=Listener()
    net.load_state_dict(frozen['state'])
    net.eval().requires_grad_(False)
    out=dict(seed=SEED,epochs=EPOCHS,torch=str(torch.__version__),threads=torch.get_num_threads(),
             seconds=seconds,parameters=sum(p.numel() for p in net.parameters()),
             classes=ACTS,clips=len(rows),threshold=threshold,
             sha256=hashlib.sha256(save.read_bytes()).hexdigest(),
             corpus_sha256=hashlib.sha256((folder/'clips.json').read_bytes()).hexdigest(),
             train_loss=curve)
    for split in ('train','dev','known_text','test'):
        data=load(folder,rows,split,net)
        out[split]=report(net,data,threshold)
        print(split,out[split]['final'],flush=True)
    out['stream']=stream_check(folder,net,data)
    # No VAD in this experiment. Explicitly expose non-speech false activations.
    generator = torch.Generator().manual_seed(518)
    out['non_speech'] = {}
    for name, audio in [('silence', torch.zeros(1, RATE)),
                        ('quiet_noise', .01*torch.randn(32, RATE, generator=generator))]:
        final = net(net.frames(audio))[:, -1].softmax(-1)
        out['non_speech'][name] = dict(clips=len(audio), accepted=int((prediction(final, threshold)<6).sum()))

    print(out['stream'])
    (HERE/'results.json').write_text(json.dumps(out,indent=2)+'\n')


if __name__=='__main__':
    run(Path(sys.argv[1]))
