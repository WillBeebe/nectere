"""Annotated games and a compact ledger for the 20 uncapped reference draws."""
import csv
import io
import json
from pathlib import Path
import chess
import chess.pgn
import common
from score_gate import defense


def main():
    panel = json.loads(Path("primary_scores.json").read_text())["original"]
    scores = {a:{(row["opening"],row["white"]):row["outcome"] for row in r["games"]}
              for a,r in panel["reference_draws"].items()}
    cases = {(row["opening"],row["white"]):row
             for row in json.loads(Path("sensitivity.json").read_text())["cases"]}
    records = []
    with open("draws.csv","w",newline="") as f:
        out = csv.writer(f,lineterminator="\n")
        players = ("learned","strict","pace","guard","random","gate")
        out.writerow(["Opening","Color","Uncapped","Previous hard cap","Pacing","Defender",
                      "Random","Learned switch","Switch ending","Node visits","Decision count",
                      "Eligible","Wakes","Draws from 16 alternative schedules"])
        for g in common.records("games.jsonl"):
            key = g["opening"],g["white"]
            if g["arm"]!="gate" or key not in cases:
                continue
            assert scores["gate"][key]==defense.category(g)
            b = common.board(g["moves"])
            rec = chess.pgn.Game.from_board(b)
            w = g["white"]
            rec.headers.update(Event="Reference draws with learned switch",Round=str(g["opening"]),
                               White="Switch" if w else "Stockfish 1024",
                               Black="Stockfish 1024" if w else "Switch",Termination=g["termination"])
            used=eligible=wakes=0
            notes=[]
            for ply,node in enumerate(rec.mainline()):
                if ply<6 or (ply%2==0)!=w:
                    continue
                j=(ply-6)//2
                t,route=g["trace"][j],g["routing"][j]
                used+=t[1]
                if not route:
                    continue
                eligible+=1
                wakes+=int(route[1])
                choice = "Defender" if route[1] else "Pacing"
                node.comment = (f"{choice}. Target {route[2]} nodes. Used {t[1]}. "
                                f"Completed {t[2]} plies. Game balance {1682997-used}.")
                notes.append(node.comment)
            assert used<=1682997
            out.writerow([key[0],"White" if w else "Black",*[scores[a][key] for a in players],
                          g["termination"],used,len(g["trace"]),eligible,wakes,cases[key]["draws"]])
            pgn=str(rec)
            check=chess.pgn.read_game(io.StringIO(pgn))
            assert check and not check.errors and list(check.mainline_moves())==b.move_stack
            assert [node.comment for node in check.mainline() if node.comment]==notes
            records.append(pgn)
    assert len(records)==20
    Path("draws.pgn").write_text("\n\n".join(records)+"\n\n")


if __name__=="__main__":
    main()
