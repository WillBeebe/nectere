package server

import "testing"

func TestDashboardDecisionRevisionAndLazyNotes(t *testing.T) {
	for _, mode := range []string{"store", "legacy"} {
		t.Run(mode, func(t *testing.T) {
			var modules []string
			if mode == "store" {
				modules = appJSFamilyModules("store")
			}
			modules = append(modules, "assets/js/05_swarm.js", "assets/js/05_swarm_chrome.js")
			runJSHarness(t, "decision-revision", modules, false, `
const noop = () => {};
const hidden = {classList:{contains: key => key === 'hidden'}};
let notesOpen = false, reads = 0, announcements = [];
const badge = {};
const region = {
  classList:{add:noop,remove:noop}, cards:[],
  set innerHTML(s){this.cards=[]}, appendChild(card){this.cards.push(card)}
};
const qs = id => ({
  'swarm-blockers':region, 'subtab-blackboard-badge':badge,
  'subtab-blackboard':{classList:{contains:()=>notesOpen}}, 'subtab-members':hidden,
  'swarm-switcher-popover':hidden
})[id] || null;
globalThis.CSS = {escape:String};
globalThis.document = {activeElement:null,createElement(){
  const input = {value:'',addEventListener(k,fn){this[k]=fn}};
  return {dataset:{},input,querySelector(q){
    if (q.includes('.q-free-input') || q === '[data-attn-input]') return input;
    return null;
  }};
}};
let sw = {swarm_id:'a',title:'A',status:'active',board_seq:1,attention:[]};
let count = 3;
const N = window.__nectere = {
  state:{}, fmt:{qs, esc:String,redactPaths:String,glyphHtml:()=>''},
  dom:{hide:noop,btnHtml:()=>'',delegateClick:noop},outcome:{attach:noop},
  ui:{setOutage:noop, updateFreshnessUI:noop,announceMilestone:s=>announcements.push(s)},
  api:{currentConvId:()=>'', createUsageSync:()=>noop, setTabTitle:noop,
    async fetch(path){
      if(path==='/api/swarms') return {swarms:[sw]};
      if(path.includes('/board')) return {entries:[],head_seq:sw.board_seq};
      return {swarm:sw,blackboard_count:count};
    },
    async getSwarmBlackboard(){reads++; return {entries:[{swarm_id:sw.swarm_id}]}}
  }
};
`, `
runPromise((async()=>{
  const C = N._swarmInternals;
  Object.assign(C, {
    bindSwarmStoreSubscriptions:noop,renderSwarmBreadcrumb:noop,renderSwarmHeaderV3Badges:noop,
    renderSwarmBlackboard:noop,refreshWorkspacePeers:noop,
    renderSwarm(){C.renderSwarmBlockers(C.view().activeSwarm); C.renderSubtabBadges()}
  });
  const refresh = async () => {
    await C.refreshSwarmView();
    assert(!C.view().consecutiveErrors,'refresh succeeded');
  };
  await refresh();
  assert(reads===0 && badge.textContent==='3','hidden notes need only the detail count');
  const question = {kind:'pending_question',id:'q',revision:'one',pending:true,questions:[{question:'Which target?'}]};
  const escalation = {kind:'rework_exhausted',id:'e',revision:'one',pending:true};
  sw = {...sw,attention:[question,escalation]};
  await refresh();
  const type = (i,value) => {
    const input = region.cards[i].input;
    input.value=value; input.input();
  };
  type(0,'old answer');
  type(1,'old guidance');
  // Force a full redraw without changing the decisions.
  C.domKeyCache.delete(region);
  sw = {...sw,board_seq:2};
  await refresh();
  assert(region.cards[0].innerHTML.includes('old answer') && region.cards[1].input.value==='old guidance','same decisions preserve drafts');
  assert(announcements.length===2 && reads===0,'no repeated announcements or hidden reads');
  sw = {...sw,attention:[{...question,revision:'two',questions:[{question:'Which branch?'}]},escalation]};
  await refresh();
  assert(!region.cards[0].innerHTML.includes('old answer') && region.cards[1].input.value==='old guidance','only revised answer cleared');
  sw = {...sw,attention:[sw.attention[0],{...escalation,revision:'two'}]};
  await refresh();
  await refresh();
  assert(region.cards[1].input.value==='' && announcements.length===4,'each changed decision announced once');
  assert(Object.keys(C.view().attentionDrafts).length===1,'stale drafts pruned');
  notesOpen=true;
  await refresh();
  assert(reads===1,'visible notes loaded');
  notesOpen=false;
  count=4;
  sw = {...sw,board_seq:3};
  await refresh();
  assert(reads===1 && badge.textContent==='4','hidden notes stay lazy with an updated count');
  await C.refreshSwarmBlackboard(true);
  assert(reads===2,'explicit refresh still works');
  count=undefined;
  sw = {...sw,board_seq:4};
  await refresh();
  assert(reads===3,'server without counts keeps the badge fallback');
})());
`)
		})
	}
}
