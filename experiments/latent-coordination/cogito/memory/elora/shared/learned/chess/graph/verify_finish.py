"""Verify the complete matched panel with a 512-half-move safety limit."""
import json
from pathlib import Path
import sys
import chess

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import score
from review import ident, outcomes, compare, records
from finish import panels

score.LIMIT=512
def main():
    extra=records('continued.jsonl')
    lookup={(r['depth'],r['opening'],r['white']):r for r in extra}
    assert len(lookup)==len(extra)
    data=panels()
    panel=json.load(open('panel.json'))
    summary={}
    with open("graph/continued.pgn","w") as f:
        for depth,rows in data.items():
            continued=[]
            total=0
            rows.sort(key=ident)
            for game in rows:
                if game['termination']=='CAP':
                    final=lookup.pop((depth,*ident(game)))
                    assert final['moves'].split()[:180]==game['moves'].split()
                    game.update(final)
                    if depth==10:
                        assert [t[0] for t in game['extra']]==game['moves'].split()[180+(not game['white'])::2]
                    continued.append(game)
                total+=score.replay(game,panel[game['opening']-193],f)
            s=summary[depth]=outcomes(rows)
            s['continued']=outcomes(continued)
            s['verified_plies']=total
            s['longest_plies']=max(len(g['moves'].split()) for g in rows)
    assert not lookup
    for old in (2,3):
        summary[10][f'vs_{old}']=compare(data[10],{ident(r):r for r in data[old]})
    Path('graph/continued_scores.json').write_text(json.dumps(summary,indent=2)+'\n')
    print(summary)
if __name__=='__main__':
    main()
