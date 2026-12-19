"""Build the offline depth comparison from the completed, verified games."""
from pathlib import Path
import sys
import json
import chess
from finish import panels

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from viewer import replay

extra={(r['depth'],r['opening'],r['white']):r for r in map(json.loads,open("graph/continued.jsonl"))}
games={}
for d,rows in panels().items():
    for g in rows:
        idx,white=g['opening'],g['white']
        k=f"sf1024-{idx}-{'w' if white else 'b'}"
        p=games.setdefault(k,{})
        if g["termination"]=="CAP":
            g.update(extra[d,idx,white])
        if d==10:
            trace=g['trace']+g.get('extra',[])
            p["trace"]=trace
            g.update(nodes=sum(t[2] for t in trace),changed=0)
        p[{2:"greedy",3:"search",10:"taught"}[d]]=replay(g)
for k,p in games.items():
    a,b=p["search"]["m"].split(),p["taught"]["m"].split()
    i=next((i for i in range(min(len(a),len(b))) if a[i]!=b[i]),None)
    p["fork"]=None
    if i is not None:
        assert (i%2==0)==k.endswith('w')
        board=chess.Board()
        for m in a[:i]:board.push_uci(m)
        p["fork"]=dict(ply=i,fen=board.board_fen())
examples=[k for k,g in games.items() if g['taught']['r']==1 and g['search']['r']==-1]
initial=sorted(examples,key=lambda k:len(games[k]['taught']['s']))[len(examples)//2]
template=Path("viewer.template.html").read_text()
template=template.replace('4,608 games · 256 openings','384 games · 64 openings').replace('When did memory change a move?', 'How far did the search look?')
template=template.replace('Replay the same opening with three policies. The first example is a win with FARI and a loss without it.', 'Compare the same opening and color at three search depths. The first example is a ten-ply win and a three-ply loss.')
template=template.replace('<option value="sf64">Stockfish 19 · 64 nodes</option><option value="greedy">Greedy player</option>','')
template=template.replace('Better with FARI','Better at 10 plies').replace('Worse with FARI','Worse at 10 plies').replace('i<=448','i<=256')
template=template.replace('>Greedy</button>','>2 plies</button>').replace('>Lookahead</button>','>3 plies</button>').replace('>+ FARI</button>','>10 selective</button>')
template=template.replace('First difference with FARI','Inside the ten-ply search').replace('View this decision','First split from three plies')
template=template.replace("function switchMode", """function counters(){
 const turn=Math.floor((ply-7-($('side').value==='b'?1:0))/2);
 const tr=group.trace[turn];
 if(mode!=='taught'||!tr){
  $('difference').innerHTML='';
  $('explain').textContent='Choose 10 selective and advance past the six supplied half-moves to inspect a decision.';
  return;
 }
 const fmt=v=>v.toLocaleString('en-US');
 $('difference').innerHTML='<table><tbody>'+
   [['Selected move',tr[0]],['Legal moves',tr[10]],['Nodes searched',fmt(tr[2])],['Table returns',fmt(tr[4])],['Move-loop cutoffs',fmt(tr[5])],['Reduced probes',fmt(tr[6])],['Engine time',(tr[9]/1000).toFixed(2)+' ms']].map(x=>'<tr><td>'+x[0]+'</td><td>'+x[1]+'</td></tr>').join('')+'</tbody></table>';
 $('explain').textContent='Latest player decision. Every legal root move was considered. Later quiet moves can be searched less deeply.';
}
function switchMode""")
template=template.replace('const p=boardAt(line,ply)', 'counters();const p=boardAt(line,ply)')
template=template.replace("const f=group.fork;"+template.split("const f=group.fork;")[1].split("$('jump').disabled")[0],"const f=group.fork;")
template=template.replace("switchMode(mode==='greedy'?'taught':mode,group.fork.ply+1)","switchMode('taught',group.fork.ply+1)")
template=template.replace("g.n.toLocaleString('en-US')+' nodes in this game'","line.length+' half-moves in this game'")
template=template.split('<footer>')[0]+"""<footer>Each rate covers 128 games against Stockfish 19 with a 1,024-node target per move. Selective depth ten uses alpha-beta bounds, a position cache, late move reductions and null-move pruning. A ply is one player's turn. All three settings can extend tactical lines by up to two extra plies. Draws are included in the denominator. Records include continuations past the original move limit.</footer>"""+template.split('</footer>')[1]
html=template.replace('__GAMES__',json.dumps({'games':games,'initial':initial},separators=(',',':')))
Path('graph/replay.html').write_text(html)
print(initial)
