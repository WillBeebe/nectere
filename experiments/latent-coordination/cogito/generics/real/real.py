"""Frozen tracked Go field links. Each row is (relation, key, value)."""
import json
import random
from pathlib import Path


def _boards():
    snapshot=json.loads(Path(__file__).with_name("snapshot.json").read_text())
    for index, board in enumerate(snapshot["boards"]):
        rng=random.Random(7117+index)
        facts=board["facts"]
        nodes=sorted({x for k,_,v,*_ in facts for x in (k,v)})
        relations=sorted({r for _,r,*_ in facts})
        def ids(labels):
            # Zero is a real symbol. None alone means no edge.
            numbers=[0]+rng.sample(range(1,65536),len(labels)-1)
            rng.shuffle(numbers)
            return dict(zip(labels,numbers))
        node,rel=ids(nodes),ids(relations)
        rows=[(rel[r],node[k],node[v]) for k,r,v,*_ in facts]
        if len({(r,k) for r,k,v in rows})!=len(rows):
            raise ValueError("duplicate relation and key")
        yield board,rows,node,rel


def cases():
    """Yield independent queries. Only rows, key and path are inputs."""
    for board,rows,node,rel in _boards():
        # Symbolic oracle is independent of the packed query implementation.
        facts={(k,r):v for k,r,v,*_ in board["facts"]}
        for k,p in board["queries"]:
            answer=k
            for r in p:
                answer=facts.get((answer,r))
                if answer is None:
                    break
            yield dict(domain="go_public_api",kind=f"go_hop{len(p)}",rows=rows.copy(),
                       key=node[k],path=[rel[r] for r in p],expected=node.get(answer))
