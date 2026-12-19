from benchmark import here, engine, analyze
import argparse, json, os, time
import multiprocessing as mp
import chess, chess.engine, chess.pgn


def sample():
    positions=[]
    covered=set()
    for i,g in enumerate(json.loads((here.parent/'eval.json').read_bytes())):
        if g['opening'] in covered:continue
        b=chess.Board()
        for j,m in enumerate(g['moves'].split(),1):
            b.push_uci(m)
            if j<52 or j%2 or b.halfmove_clock>8 or b.is_check() or b.is_game_over():continue
            n=chess.popcount(b.occupied)
            if not 5<=n<=7 or b.queens or not b.pawns:continue
            material=[sum(len(b.pieces(k,c))*v for k,v in enumerate([0,1,3,3,5,9,0]) if k)
                      for c in [True,False]]
            if abs(material[0]-material[1])>1 or min(material)<1 or b.legal_moves.count()<2:continue
            positions.append(dict(opening=g['opening'],index=i,ply=j,fen=b.fen(),material=material))
            covered.add(g['opening'])
            break
        if len(positions)==16:break
    assert len(positions)==16
    return positions


def setup():
    global sf,proc
    proc=engine()
    sf=chess.engine.SimpleEngine.popen_uci(os.environ['STOCKFISH'])
    sf.configure({'Threads':1,'Hash':16})


def finish(b,white):
    end=b.outcome()
    if end: return (0 if end.winner is None else 1 if end.winner==white else -1),end.termination.name
    if b.is_fifty_moves():return 0,'FIFTY'
    if b.is_repetition(3):return 0,'THREEFOLD'
    if len(b.move_stack)>=180:return 0,'CAP'


def play(job):
    pos,white,d=job
    start=time.monotonic()
    b=chess.Board(pos['fen'])
    calls=[]
    while finish(b,white) is None:
        if b.turn==white:
            row=analyze(proc,b,d)
            calls.append(row)
            b.push_uci(row['move'])
        else:
            mv=sf.play(b,chess.engine.Limit(nodes=1024),game=(pos["index"],white,d)).move
            assert mv in b.legal_moves
            b.push(mv)
    outcome,cause=finish(b,white)
    return {**pos,'white':white,'depth':d,'moves':' '.join(map(str,b.move_stack)),'result':outcome,
            'termination':cause,'calls':calls,'seconds':time.monotonic()-start}


def verify(games,positions,d):
    assert {(g['index'],g['white']) for g in games}=={(p['index'],w) for p in positions for w in (True,False)}
    assert len(games)==2*len(positions)
    games.sort(key=lambda g:(g['index'],not g['white']))
    with (here/f'd{d}.pgn').open('w') as f:
        for g in games:
            white=g['white']
            b=chess.Board(g['fen'])
            i=0
            for m in g['moves'].split():
                assert finish(b,white) is None
                if b.turn==white:
                    row=g['calls'][i]
                    assert row['depth']==d and m==row['move'] and b.legal_moves.count()==row['choices']
                    i+=1
                b.push_uci(m)
            assert i==len(g['calls']) and finish(b,white)==(g['result'],g['termination'])
            record=chess.pgn.Game.from_board(b)
            us,them=f'Depth {d}','Stockfish 19 nodes 1024'
            record.headers.update(Event="Sparse chess endings",Site="Mac",Round=str(g['opening']),
                                  White=us if white else them,Black=them if white else us,Termination=g['termination'])
            record.headers['Result']='*' if g['termination']=='CAP' else (
                '1/2-1/2' if not g['result'] else '1-0' if white==(g['result']==1) else '0-1')
            print(record,file=f,end='\n\n')
    summary={k:sum(g['result']==v for g in games) for k,v in [('wins',1),('losses',-1),('stops',0)]}
    rows=[r for g in games for r in g['calls']]
    for name in ['nodes','seconds','hits','cuts','choices']:summary[name]=sum(r[name] for r in rows)
    summary.update(decisions=len(rows),plies=sum(len(g['moves'].split()) for g in games),
                   depth=d,nodes_per_decision=summary['nodes']/len(rows))
    print(summary)
    (here/f'd{d}-scores.json').write_text(json.dumps(summary,indent=2)+'\n')


if __name__=='__main__':
    ap=argparse.ArgumentParser()
    ap.add_argument('--depth',type=int,default=10)
    ap.add_argument('--workers',type=int,default=4)
    args=ap.parse_args()
    d=args.depth
    positions=sample()
    (here/'positions.json').write_text(json.dumps(positions,indent=2)+'\n')
    path=here/f'd{d}.jsonl'
    games=[json.loads(row) for row in path.read_text().splitlines()] if path.exists() else []
    completed={(g['index'],g['white']) for g in games}
    jobs=[(p,w,d) for p in positions for w in (True,False) if (p['index'],w) not in completed]
    if jobs:
        with mp.Pool(args.workers,initializer=setup) as pool,path.open('a') as f:
            for g in pool.imap_unordered(play,jobs):
                print(json.dumps(g,separators=(',',':')),file=f,flush=True)
                games.append(g)
                print(len(games),g['index'],g['white'],g['result'],g['termination'],len(g['calls']),round(g['seconds'],2))
    verify(games,positions,d)
