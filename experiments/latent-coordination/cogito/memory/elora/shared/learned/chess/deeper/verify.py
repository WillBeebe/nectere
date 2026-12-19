"""Check exact-search traces against the original game records and the legal referee."""
import json
import statistics
from collections import Counter
from pathlib import Path
from sparse import sample, verify

here=Path(__file__).resolve().parent


def main():
    positions = json.loads((here/'positions.json').read_bytes())
    assert positions==sample()
    games = [json.loads(r) for r in (here/'d10.jsonl').read_text().splitlines()]
    assert len(games)==len(positions)*2
    source = {row['index']:row for row in positions}
    for g in games:
        assert all(g[k]==v for k,v in source[g['index']].items())
        assert g['depth']==10
        for r in g['calls']:
            assert r['depth']==10 and r['seconds']>0
            assert 0<=r['cuts']<=r['nodes'] and 0<=r['hits']<=r['nodes']
    verify(games,positions,10)
    for index in (0,193,194):
        row=json.loads((here/f'benchmark-{index}.json').read_bytes())
        assert [q['depth'] for q in row['runs']]==list(range(4,11))
    for index,sourcefile in ((193,'bench.json'),(0,'middlegame.json')):
        first=json.loads((here/sourcefile).read_bytes())
        rerun=json.loads((here/f'benchmark-{index}.json').read_bytes())
        assert first['fen']==rerun['fen']
        if index:
            for a,b in zip(first['rows'],rerun['runs'],strict=True):
                assert all(a[k]==b[k] for k in ('depth','nodes','move','score'))
        else:
            m,s,n=first['stdout'].split()
            last=rerun['runs'][-1]
            assert (m,int(s),int(n))==(last['move'],last['score'],last['nodes'])
    for color in (True,False):
        print('white' if color else 'black',dict(Counter(g['result'] for g in games if g['white']==color)))
    print('endings',dict(Counter(g['termination'] for g in games)))
    calls=[r for g in games for r in g['calls']]
    print('median seconds',statistics.median(r['seconds'] for r in calls))
    print('median nodes',statistics.median(r['nodes'] for r in calls))


if __name__=='__main__':
    if not __debug__:
        raise RuntimeError('Keep assertions enabled')
    main()
