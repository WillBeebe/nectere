"""Supplement mostly decided games with self-play and matched endgame material."""
import json
import multiprocessing as mp
from pathlib import Path
import random
import sys

import chess
import positions


def cases():
    seen = {line["fen"].split()[0] for line in map(json.loads,open("samples.jsonl"))}
    for row in map(json.loads,open("../../train.jsonl")):
        fen = row["fen"]
        if fen.split()[0] not in seen:
            seen.add(fen.split()[0])
            yield row["opening"], fen
    rng = random.Random(2941576)
    made = 0
    while made < 6400:
        b = chess.Board(None)
        b.fullmove_number = rng.randrange(35,145)
        b.turn = rng.choice([True,False])
        b.halfmove_clock = rng.randrange(46)
        heavy = rng.choice(["r","b","n","q","rr","rb","rn","bb","bn","", "r","b","n"])
        count = rng.randrange(1 if not heavy else 0,5)
        side = "k"+heavy+"p"*count
        rival = "k"+heavy+"p"*max(0,count+rng.choice([-1,0,0,0,1]))
        sqs = rng.sample(range(64), len(side)+len(rival))
        for sq,sym in zip(sqs,side.upper()+rival):
            b.set_piece_at(sq,chess.Piece.from_symbol(sym))
        if not b.is_valid() or b.is_game_over() or b.legal_moves.count()<2 or b.board_fen() in seen:
            continue
        seen.add(b.board_fen())
        made += 1
        yield -made,b.fen()


if __name__=="__main__":
    jobs=list(cases())
    print(len(jobs),flush=True)
    with open("balanced.jsonl","x") as out, mp.Pool(int(sys.argv[1]),positions.samples.start) as pool:
        for i,r in enumerate(pool.imap(positions.collect,jobs,chunksize=4),1):
            if r:
                print(json.dumps(r,separators=(",",":")),file=out)
            if i%500==0 or i==len(jobs):
                out.flush()
                print(i,flush=True)
