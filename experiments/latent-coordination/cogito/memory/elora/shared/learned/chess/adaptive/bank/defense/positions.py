"""Late chess positions from games with opening IDs 193..448, before either challenge panel."""
import json
import multiprocessing as mp
from pathlib import Path
import random
import sys

import chess

BASE = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(BASE))
import engine
import samples


def features(board, history):
    own, other = board.turn, not board.turn
    def material(color):
        return sum(w*board.pieces_mask(k,color).bit_count() for k,w in enumerate((0,1,3,3,5,9)) if k)
    side, rival = material(own), material(other)
    own_king, rival_king = board.king(own), board.king(other)
    extra = [side, rival, side-rival, abs(side-rival), int(side<=rival),
             board.halfmove_clock, chess.square_distance(own_king, rival_king),
             len(board.attackers(other,own_king)), len(list(board.generate_legal_captures()))]
    for c in (own,other):
        bb = board.occupied_co[c] & ~board.kings
        extra.extend((board.pieces_mask(chess.PAWN,c).bit_count(),
                      sum(board.is_attacked_by(not c,sq) for sq in chess.scan_forward(bb)),
                      max((chess.square_rank(sq) if c else 7-chess.square_rank(sq)
                           for sq in board.pieces(chess.PAWN,c)), default=0)))
    return engine.features(board,history[:3]) + extra


def select():
    sources = [(json.loads(Path("../../../deep.json").read_text()),14),
               (list(map(json.loads,Path("../../../graph/continued.jsonl").read_text().splitlines())),20)]
    seen = set()
    rng = random.Random(68029)
    for games, count in sources:
        for g in games:
            assert 193 <= g["opening"] < 449
            board = chess.Board()
            cases = []
            for uci in g["moves"].split():
                if board.ply()>=48 and board.turn == g["white"] and board.legal_moves.count()>1:
                    fen = board.fen()
                    if fen not in seen:
                        cases.append(fen)
                board.push_uci(uci)
            for fen in rng.sample(cases,min(count,len(cases))):
                if fen not in seen:
                    seen.add(fen)
                    yield g["opening"], fen


def collect(job):
    idx, fen = job
    board = chess.Board(fen)
    r, passes = engine.search(samples.proc, board, engine.BASE)
    if len(passes)<3 or abs(passes[2].score)>29000:
        return None
    a, b = passes[2].move, r.move
    low = samples.labels.judgment(board,a)
    high = low if a==b else samples.labels.judgment(board,b)
    return dict(opening=idx, fen=fen, x=features(board,passes), short=a, long=b,
                cheap=low, deep=high, depth=r.depth)


if __name__=="__main__":
    jobs=list(select())
    print(len(jobs),"positions",flush=True)
    with open("samples.jsonl","x") as out, mp.Pool(int(sys.argv[1]),samples.start) as pool:
        for i,r in enumerate(pool.imap(collect,jobs,chunksize=4),1):
            if r:
                print(json.dumps(r,separators=(",",":")),file=out)
            if i%500==0 or i==len(jobs):
                out.flush()
                print(i,flush=True)
