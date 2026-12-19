"""Fixed-depth study of endings taken from the chess evaluation."""
import argparse
import json
from pathlib import Path
import subprocess
import chess

HERE = Path(__file__).resolve().parent
PANEL = [(432,61),(738,80),(846,64),(18,65),(540,60),(1674,70)]


def extract(game, ply):
    board=chess.Board()
    for move in game['moves'].split()[:ply]:
        board.push_uci(move)
    assert board.is_valid() and len(board.piece_map())==3 and not board.is_check()
    assert board.legal_moves.count()>=3 and not board.has_legal_en_passant()
    assert not board.castling_rights and board.halfmove_clock+20<100
    return board


def search(exe, board, depth, alpha):
    text=f'{depth} {int(alpha)} {board.fen()}\n'
    row=json.loads(subprocess.check_output([exe],input=text,text=True))
    assert set(row['moves'])=={m.uci() for m in board.legal_moves}
    assert row['score']==max(row['moves'].values())==row['moves'][row['pv'][0]]
    assert row['nodes']==row['hits']+row['expanded']+row['leaves']
    assert row['max_ply']==depth
    line=board.copy()
    for move in row['pv']:
        assert not line.is_game_over()
        line.push_uci(move)
    if abs(row['score'])>29000:
        assert line.is_checkmate() and len(row['pv'])==30000-abs(row['score'])
    else:
        assert len(row['pv'])==depth or line.is_game_over()
    if not alpha:
        assert not row['cutoffs'] and row['nodes']==row['hits']+row['unique']
    row['pv_final_fen']=line.fen()
    return row


def main():
    p=argparse.ArgumentParser()
    p.add_argument('--exe',type=Path,required=True)
    p.add_argument('--out',type=Path,required=True)
    p.add_argument('--reference',type=Path,required=True)
    args=p.parse_args()
    games=json.loads((HERE.parent/'eval.json').read_text())
    results=[]
    for idx,ply in PANEL:
        board=extract(games[idx],ply)
        print(idx,ply,board.fen(),flush=True)
        # Original engine, no transposition table or extensions.
        source = subprocess.check_output([args.reference], input=f'5 0 {board.fen()}\n', text=True).split()
        shallow=search(args.exe,board,5,True)
        assert shallow['moves']=={source[j]:int(source[j+1]) for j in range(0,len(source)-1,2)}
        row=dict(eval_index=idx,ply=ply,fen=board.fen(),reference_depth=5,
                 reference_calls=int(source[-1]),tests=[])
        for depth in (10,20):
            a=search(args.exe,board,depth,True)
            b=search(args.exe,board,depth,False)
            assert a['moves']==b['moves']
            print(depth,a['score'],a['nodes'],a['ms'],b['nodes'],b['ms'],flush=True)
            row['tests'].append(dict(ordered_alpha_beta=a,all_edges=b))
        results.append(row)
        args.out.write_text(json.dumps(results,indent=2)+'\n')


if __name__=='__main__':
    main()
