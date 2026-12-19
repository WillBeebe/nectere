"""Independently replay full games with python-chess, report paired opening-level results."""
from collections import Counter
import hashlib
import json
from pathlib import Path
from statistics import mean, stdev
import chess
import chess.pgn
from league import LIMIT, read_packet


def replay(g,line,save_pgn=False):
    moves=g['moves'].split()
    assert ' '.join(moves[:6])==line and 6<=len(moves)<=LIMIT
    board=chess.Board()
    for move in moves:
        assert board.outcome() is None and not board.is_repetition(3) and not board.is_fifty_moves()
        board.push_uci(move)
    end=board.outcome()
    reason=end.termination.name if end else (
        'THREEFOLD' if board.is_repetition(3) else
        'FIFTY' if board.is_fifty_moves() else
        'CAP' if board.ply()==LIMIT else None)
    winner=end.winner if end else None
    assert reason and reason==g['termination']
    assert g['result']==(0 if winner is None else 1 if winner==g['white'] else -1)
    if save_pgn:
        record=chess.pgn.Game.from_board(board)
        friend="Cogitamus "+g['arm']
        rival="Greedy" if g['opponent']=='greedy' else "Stockfish 19 nodes "+g['opponent'][2:]
        record.headers.update(Event="Chess transfer test",Site="Mac",Round=str(g['opening']),
                              White=friend if g['white'] else rival,
                              Black=rival if g['white'] else friend,Termination=reason)
        # Leave a move-limit stop unfinished, not an official draw.
        record.headers['Result']='*' if reason=='CAP' else ('1/2-1/2' if winner is None else '1-0' if winner else '0-1')
        print(record,file=save_pgn,end='\n\n')
    return len(moves)


def interval(seq):
    assert len(seq)==512
    pairs=[(a+b)/2 for a,b in zip(seq[::2],seq[1::2])]
    m=mean(pairs)
    h=1.97*stdev(pairs)/(len(pairs)**.5)
    return dict(estimate_pct=round(100*m,3),opening_95_pct=[round(100*(m-h),3),round(100*(m+h),3)])


def report(rows):
    wins=[int(g['result']==1) for g in rows]
    losses=sum(g['result']==-1 for g in rows)
    return dict(wins=sum(wins),losses=losses,stops=len(rows)-sum(wins)-losses,
                win_rate=interval(wins),endings=dict(Counter(g['termination'] for g in rows)),
                positions=sum(g['calls'] for g in rows),root_choices=sum(g['roots'] for g in rows),
                nodes=sum(g['nodes'] for g in rows),eligible=sum(g['eligible'] for g in rows),
                hits=sum(g['hits'] for g in rows),changed=sum(g['changed'] for g in rows))


def main():
    training=json.load(open('train.json'))
    games=json.load(open('eval.json'))
    original=json.load(open('openings.json'))
    panel=json.load(open('panel.json'))
    assert len(training)==192 and len(games)==4608 and len(panel)==256
    seen=set()
    for line in original[:193]+panel:
        b=chess.Board()
        for m in line.split(): b.push_uci(m)
        assert b.ply()==6 and b.board_fen() not in seen
        seen.add(b.board_fen())
    bonuses=Counter();support=Counter()
    train_plies=0
    for i,g in enumerate(training):
        assert g['opening']==i
        train_plies+=replay(g,original[i])
        bonuses.update(g.get('margin',{}));support.update(g.get('support',{}))
    expected={int(k):max(-12,min(12,round(50*v/(18+support[k])))) for k,v in bonuses.items() if support[k]>=8}
    assert read_packet()=={k:v for k,v in expected.items() if v}
    traces={}
    eval_plies=0
    with open('games.pgn','w') as pgn:
        for g in games:
            idx=g['opening']
            assert 193<=idx<449
            eval_plies+=replay(g,panel[idx-193],pgn)
            k=g['opponent'],g['arm'],idx,g['white']
            assert k not in traces
            traces[k]=g
    summary={'rules':len(read_packet()),'training_games':len(training),'training_plies':train_plies,
             'games':len(games),'plies':eval_plies,'opponents':{}}
    for opp in ('greedy','sf64','sf1024'):
        data={arm:[traces[opp,arm,i,w] for i in range(193,449) for w in (True,False)]
              for arm in ('greedy','search','taught')}
        stats={arm:report(rows) for arm,rows in data.items()}
        for arm,ref in [('search','greedy'),('taught','search')]:
            diffs=[int(a['result']>0)-int(b['result']>0) for a,b in zip(data[arm],data[ref])]
            stats[arm+'_minus_'+ref]=dict(**interval(diffs),more=diffs.count(1),fewer=diffs.count(-1))
        summary['opponents'][opp]=stats
        print(opp, {a:stats[a]['win_rate'] for a in data},stats['taught_minus_search'])
    print(summary['games'],summary['plies'])
    Path('scores.json').write_text(json.dumps(summary,indent=2,sort_keys=True)+'\n')
    paths=['openings.json','train.json','entries.tsv','memory/teachers.ftm','panel.json','eval.json','scores.json','games.pgn']
    Path('data.sha256').write_text(''.join(f'{hashlib.sha256(Path(p).read_bytes()).hexdigest()}  {p}\n' for p in paths))


if __name__=='__main__':
    main()
