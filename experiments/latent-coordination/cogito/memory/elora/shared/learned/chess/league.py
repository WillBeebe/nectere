"""A small chess search policy, tested with and without durable advice."""
import sys, os, json, random, subprocess, time
from collections import Counter
from pathlib import Path
import multiprocessing as mp
import chess
import chess.engine

LIMIT=180
def save(path,data):
    with open(path,'x') as f:
        json.dump(data,f,separators=(',',':'))
        f.write('\n')

def start(advice):
    global player, book, sf
    player=subprocess.Popen([os.environ['PLAYER']],stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True)
    sf=None
    book=advice

def options(b,depth=2,extra=2):
    print(depth,extra,b.fen(),file=player.stdin,flush=True)
    words=player.stdout.readline().split()
    nodes=int(words.pop())
    cand={chess.Move.from_uci(s):int(v) for s,v in zip(words[::2],words[1::2],strict=True)}
    assert set(cand)==set(b.legal_moves),b.fen()
    return cand,nodes

def key(b,m):
    """A feature vocabulary shared by the teacher and receiver."""
    rank=chess.square_rank(m.to_square)
    f=chess.square_file(m.to_square)
    phase=0 if b.ply()<20 else (2 if chess.popcount(b.occupied)<=11 else 1)
    return (phase*256+b.piece_type_at(m.from_square)*32+16*int(b.is_capture(m))
            +8*int(b.gives_check(m))+4*int(2<=rank<=5 and 2<=f<=5)
            +2*int(b.is_castling(m))+int(b.is_attacked_by(not b.turn,m.to_square)))

def openings(n):
    common="e2e4 d2d4 c2c4 g1f3 b1c3 g2g3 b2b3 f2f4".split()
    lines=set()
    rng=random.Random(501662)
    while len(lines)<n:
        b=chess.Board()
        b.push_uci(rng.choice(common))
        b.push_uci(rng.choice("e7e5 d7d5 c7c5 g8f6 b8c6 g7g6 e7e6 c7c6".split()))
        for _ in range(4):
            moves,_=options(b,1,0)
            cutoff=max(moves.values())-55
            b.push(rng.choice(sorted((m for m,v in moves.items() if v>=cutoff),key=str)))
        if not b.is_game_over() and b.board_fen() not in lines:
            lines.add(b.board_fen())
            yield " ".join(map(str,b.move_stack))

def play(job):
    global sf
    mode,opp,idx,white,line=job
    rng=random.Random(98000+idx*2+white)
    b=chess.Board()
    for s in line.split(): b.push_uci(s)
    if opp.startswith('sf') and sf is None:
        sf=chess.engine.SimpleEngine.popen_uci(os.environ["STOCKFISH"])
        sf.configure({"Threads":1,"Hash":16})
    credit=[]
    changed=eligible=queries=nodes=calls=roots=0
    while True:
        finish=b.outcome()
        if finish or b.is_repetition(3) or b.is_fifty_moves() or b.ply()>=LIMIT:break
        mine=b.turn==white
        arm=mode if mine else opp
        if arm.startswith("sf"):
            move=sf.play(b,chess.engine.Limit(nodes=int(arm[2:])),game=job).move
            assert b.is_legal(move)
        else:
            moves,cost=options(b,1,0) if arm=='greedy' else options(b,3 if arm=='deep' else 2,2)
            if mine:
                nodes+=cost
                roots+=len(moves)
                calls+=1
            best=max(moves.values())
            default=min((m for m in moves if moves[m]==best),key=str)
            move=default
            if arm=='training':
                choices=[m for m in moves if moves[m]>=best-30]
                move=rng.choice(choices)
                if len(choices)>1:
                    # Randomized advantage relative to the legal near-ties.
                    credit.append((b.turn,key(b,move),[key(b,m) for m in choices]))
            elif arm=='taught':
                choices=[m for m in moves if moves[m]>=best-24]
                if len(choices)>1:
                    eligible+=1
                    bias={m:book.get(key(b,m),0) for m in choices}
                    queries+=any(bias.values())
                    move=min(choices,key=lambda m:(-moves[m]-bias[m],-moves[m],str(m)))
                    changed+=move!=default
        b.push(move)
    if finish:
        reason=finish.termination.name
        winner=finish.winner
    else:
        winner=None
        reason='THREEFOLD' if b.is_repetition(3) else ('FIFTY' if b.is_fifty_moves() else 'CAP')
    outcome=0 if winner is None else (1 if winner==white else -1)
    history=dict(arm=mode,opponent=opp,opening=idx,white=white,moves=' '.join(map(str,b.move_stack)),
                 result=outcome,termination=reason,nodes=nodes,calls=calls,roots=roots,
                 eligible=eligible,hits=queries,changed=changed)
    if credit:
        c,n=Counter(),Counter()
        for color,k,group in credit:
            sign=0 if winner is None else 1 if color==winner else -1
            c[k]+=sign
            n[k]+=1
            for x in group: c[x]-=sign/len(group)
        history['margin']=dict(c)
        history['support']=dict(n)
    return history

def run(jobs,advice):
    with mp.Pool(4,initializer=start,initargs=(advice,)) as p:
        return list(p.imap(play,jobs))

def train():
    start({})
    lines=list(openings(256))
    save('openings.json',lines)
    jobs=[('training','training',idx,True,line) for idx,line in enumerate(lines[:192])]
    tic=time.monotonic()
    data=run(jobs,{})
    save('train.json',data)
    print('training games',len(data),'seconds',round(time.monotonic()-tic,2),Counter(g['termination'] for g in data))
    total,n=Counter(),Counter()
    for g in data:
        total.update(g.get('margin',{}))
        n.update(g.get('support',{}))
    bias={k:max(-12,min(12,round(50*v/(18+n[k])))) for k,v in total.items() if n[k]>=8}
    bias={k:v for k,v in bias.items() if v}
    print('packet',len(bias),'rules',min(bias.values()),max(bias.values()))
    with open('entries.tsv','x') as f:
        for k in sorted(bias):print(k,bias[k]+13,file=f,sep='\t')
    subprocess.run([os.environ['WIRE'],'write','memory','entries.tsv'],check=True)
    player.stdin.close();player.wait()

if __name__=='__main__' and sys.argv[1]=='train':
    train()


def read_packet():
    decoded=subprocess.check_output([os.environ['WIRE'],'read','memory'],text=True)
    rows=[tuple(map(int,line.split())) for line in decoded.splitlines()]
    assert len(rows)==len(dict(rows)) and all(1<=v<=25 for _,v in rows)
    return {k:v-13 for k,v in rows}


def trial():
    # Position 192 was a Stockfish protocol smoke test. Withhold from results.
    start({})
    lines=list(openings(449))
    player.stdin.close();player.wait()
    assert lines[:256]==json.load(open('openings.json'))
    save('panel.json',lines[193:])
    jobs=[]
    for i in range(193,449):
        for white in (True,False):
            for opp in ('greedy','sf64','sf1024'):
                for arm in ('greedy','search','taught'):
                    jobs.append((arm,opp,i,white,lines[i]))
    tic=time.monotonic()
    data=[]
    with mp.Pool(4,initializer=start,initargs=(read_packet(),)) as p:
        for i,row in enumerate(p.imap(play,jobs),1):
            data.append(row)
            if i%512==0:print(i,round(time.monotonic()-tic,2))
    save('eval.json',data)
    print(len(data),round(time.monotonic()-tic,2))


if __name__=='__main__' and sys.argv[1]=='test':
    trial()
