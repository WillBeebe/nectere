"""Supplemental depth comparison against the stronger test opponent."""
from pathlib import Path
import json
import time
import hashlib
from league import run, save
from score import interval, replay, report


def main():
    panel=json.load(open('panel.json'))
    old=[g for g in json.load(open('eval.json')) if g['arm']=='search' and g['opponent']=='sf1024']
    assert len(old)==512
    result={}
    for arm in ('search','deep'):
        jobs=[(arm,'sf1024',i,white,line) for i,line in enumerate(panel,193) for white in (True,False)]
        t=time.monotonic()
        rows=run(jobs,{})
        duration=time.monotonic()-t
        if arm=='search':
            assert rows==old, 'Repeated shallow panel differed from saved panel'
        else:
            save('deep.json',rows)
            with open('deep.pgn','w') as out:
                plies=sum(replay(g,panel[g['opening']-193],out) for g in rows)
            print('Verified deep plies',plies)
        r=report(rows)
        r['wall_seconds']=round(duration,3)
        r['nodes_per_decision']=round(r['nodes']/r['positions'],2)
        result[arm]=r
        print(arm,r)
    diffs=[int(d['result']>0)-int(s['result']>0) for d,s in zip(rows,old)]
    result['deep_minus_search']=dict(**interval(diffs),more=diffs.count(1),fewer=diffs.count(-1))
    result['verified_plies']=plies
    print(result['deep_minus_search'])
    Path('deep_scores.json').write_text(json.dumps(result,indent=2,sort_keys=True)+'\n')
    paths=['deep.json','deep.pgn','deep_scores.json']
    Path('deep.sha256').write_text(''.join(f'{hashlib.sha256(Path(p).read_bytes()).hexdigest()}  {p}\n' for p in paths))


if __name__=='__main__':
    main()
