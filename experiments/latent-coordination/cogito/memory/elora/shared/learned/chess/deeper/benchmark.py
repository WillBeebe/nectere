from pathlib import Path
import chess,json,os,subprocess,time,sys
here=Path(__file__).resolve().parent

def engine():
    return subprocess.Popen([os.environ["DEEPER"]],stdin=subprocess.PIPE,stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE,env={**os.environ,'CHESS_STATS':'1'},text=True)


def analyze(proc,b,d):
    t=time.monotonic()
    print(d,2,b.fen(),file=proc.stdin,flush=True)
    pick,score,nodes=proc.stdout.readline().split()
    elapsed=time.monotonic()-t
    hits,cuts,choices=map(int,proc.stderr.readline().split())
    assert b.legal_moves.count()==choices and b.is_legal(chess.Move.from_uci(pick))
    return dict(move=pick,score=int(score),nodes=int(nodes),seconds=elapsed,hits=hits,cuts=cuts,choices=choices,depth=d)


def main(n):
    b=chess.Board()
    if n==0:
        text=next(row['moves'] for row in json.loads((here.parent/'eval.json').read_bytes())
                  if row['opponent']=='sf1024' and row['arm']=='search' and row['white'])
        text=' '.join(text.split()[:22])
    else: text=json.loads((here.parent/'panel.json').read_bytes())[n-193]
    for m in text.split():b.push_uci(m)
    data=dict(moves=text,fen=b.fen(),runs=[])
    p=engine()
    for d in range(4,11):
        row=analyze(p,b,d)
        print(row)
        data['runs'].append(row)
        (here/f'benchmark-{n}.json').write_text(json.dumps(data,indent=2)+'\n')
    p.stdin.close()
    assert p.wait()==0

if __name__=='__main__':main(int(sys.argv[1]))
