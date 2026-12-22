package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestFlightRecorderScopedProjection(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	h := newServerTestHarness(t, true, func(c *Config) { c.DataDir = dir; c.Token = "flight-operator" })
	s, err := h.Swarms.InitSwarm(ctx, swarm.InitSwarmRequest{Title: "Test run", GoalPurpose: "private instruction", CoordinatorConvID: "private-local-123"})
	if err != nil {
		t.Fatal(err)
	}
	url := "/api/swarms/" + s.SwarmID + "/flight-recorder"
	unauth := httptest.NewRecorder()
	h.Handler.ServeHTTP(unauth, httptest.NewRequest(http.MethodGet, url, nil))
	if unauth.Code != 401 {
		t.Fatalf("unauthenticated response %d", unauth.Code)
	}
	if rec := h.doRec(http.MethodGet, "/api/swarms/remote/flight-recorder", nil); rec.Code != 404 {
		t.Fatal(rec.Code)
	}
	st, err := decisions.OpenStore(decisions.ResolveShadowDBPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	for _, id := range []string{s.SwarmID, "private-other"} {
		task := "parse"
		if id != s.SwarmID {
			task = "private-task"
		}
		err := st.RecordExperimentTrial(ctx, decisions.ExperimentTrial{SwarmID: id, TaskName: task, ExperimentID: "cost", Arm: "treatment",
			CostValid: true, CostUSD: 0.017, WTUValid: true, WorkerWTU: 110, VerifierWTU: 20, Notes: "private notes", TreatmentPct: 75, StageAtNs: 100000000, QuotaPctAtClaim: 55})
		if err != nil {
			t.Fatal(err)
		}
		err = st.RecordRoutingEvent(ctx, decisions.RoutingEvent{SwarmID: id, TaskName: task, ChosenModel: "m2", Role: "verifier", Reason: "verifier_tiering"})
		if err != nil {
			t.Fatal(err)
		}
	}
	var f flightRecord
	if got := h.recJSON(t, http.MethodGet, url, nil, &f); got != 200 {
		t.Fatal(got)
	}
	if f.ID != s.SwarmID || len(f.Trials) != 1 || f.Trials[0].Verifier != 20 || f.Trials[0].Pct != 75 || f.Trials[0].CostUSD != 0.017 || !f.Trials[0].CostKnown || !f.Trials[0].UsageKnown ||
		len(f.Routes) != 1 || f.Routes[0].Reason != "verifier_tiering" {
		t.Fatalf("%+v", f)
	}
	if raw := h.doRec(http.MethodGet, url, nil); strings.Contains(raw.Body.String(), "private") {
		t.Fatal("private fields escaped projection")
	}
}

func TestFlightRecorderBoardIsMetadataOnly(t *testing.T) {
	f := flightRecord{}
	f.addBoard(&swarm.BoardWindowResult{Truncated: true, HeadSeq: 99, Entries: []swarm.BoardEntry{
		{Action: "post", Text: "private", Seq: 97, Timestamp: time.Now()},
		{Action: "swarm_stalled", Text: "private", Meta: map[string]string{"summary": "private"}, Seq: 98, Timestamp: time.Now()},
		{Action: "swarm_stalled_recovered", Text: "private", Seq: 99, Timestamp: time.Now()},
	}})
	raw, err := json.Marshal(f)
	if err != nil || len(f.Events) != 2 || !f.Partial || strings.Contains(string(raw), "private") {
		t.Fatalf("%s %v", raw, err)
	}
}

func TestSharedHistoryExportIsIndependentOfLocalViews(t *testing.T) {
	h := newServerTestHarness(t, true)
	s := &swarm.SwarmSnapshot{SwarmID: "sw", Title: "Visible", Status: "active", GoalPurpose: "private",
		WorkspaceURIs: []string{"private"}, Members: map[string]*swarm.MemberRecord{
			"worker": {Name: "worker", ConversationID: "private", ForkSourceConvID: "private", Brief: "private", ExecTokenID: "private"},
		}, Tasks: map[string]*swarm.TaskRecord{
			"build": {Name: "build", Status: "accepted", Purpose: "private", OwnedPaths: []string{"private"}, ReportSummary: "private"},
		},
	}
	raw, err := BuildSharedSwarmUISnapshotJSON(h.Swarms, s, 0)
	if err != nil || strings.Contains(string(raw), "private") || !strings.Contains(string(raw), "accepted") || s.Tasks["build"].ReportSummary != "private" {
		t.Fatalf("%s %v", raw, err)
	}
	summary, err := BuildSharedSwarmSummaryJSON(swarm.SwarmSummary{SwarmID: "sw", GoalPurpose: "private", Title: "Visible", PruneReason: "private"}, 0)
	if err != nil || strings.Contains(string(summary), "private") || !strings.Contains(string(summary), "Visible") {
		t.Fatalf("%s %v", summary, err)
	}
}

func TestFlightRecorderTimeline(t *testing.T) {
	runJSHarness(t, "flight-recorder", []string{"assets/js/07_flight.js"}, false, "", `
globalThis.document={createElement(tag){return {tag,children:[],setAttribute(k,v){this[k]=v},append(...a){this.children.push(...a)},replaceChildren(...a){this.children=a}}}};
const F=window.__nectere.flightRecorder;
const data={events:[
  {action:'task_claimed',at:100,seq:1},
  {action:'swarm_stalled',at:200,seq:2},
  {action:'swarm_stalled_recovered',at:300,seq:3},
  {action:'task_claimed',task:'build',at:2300,seq:4},
  {action:'swarm_stalled',at:2600,seq:5},
  {action:'swarm_cancelled',at:2700,seq:6}
],trials:[{task:'build',accepted:true,duration:23,worker:100,verifier:25,usage_known:true,started:123,finished:2450,quota:50,arm:'treatment',pct:50}],routes:[{at:310,task:'build',role:'verifier',model:'medium'}]};
const r=F.derive(data);
assert(!r.pending && r.points.length===5 && r.points[1].label==='Wake requested','distinguish wake');
assert(r.points[2].label.includes('2.0 s later') && r.points[4].label==='Swarm cancelled','progress and cancellation');
const base={nodes:[{id:'Recovery'}],events:[{at:110,id:'Recovery'}],start:100};
const plus=F.extend(base,r);
assert(plus.nodes.length===4 && plus.events.length===8 && plus.nodes[1].id!=='Recovery','independent diagnostic lanes');
assert(base.events.length===1 && base.nodes.length===1 && plus.events[1].at===123 && plus.events[4].at===310,'immutable ordered merge');
assert(F.derive({...data,events:data.events.slice(0,3)}).pending,'unknown progress after wake');
const host=document.createElement('div'); let selected;
F.render(host,data,e=>{selected=e});
assert(host.children.length>=4,'trial diagnostics rendered');
host.children[0].children[1].onclick();
assert(selected.at===200,'jump to first recovery event');
host.children[2].children.at(-1).children[0].onclick();
assert(selected.at===123,'jump to trial start');
host.children[2].children.at(-1).children[1].onclick();
assert(selected.at===200,'jump to first stall in trial interval');
runPromise((async()=>{
  const panel={}; let calls=0, stopped=0, rendered=0, reply;
  document.getElementById=id=>id==='replay-flight'?panel:host;
  globalThis.AbortController=class{abort(){}};
  window.__nectere.api={fetch:()=>{calls++;return new Promise(resolve=>{reply=resolve})}};
  F.reset({swarm_id:'old'},()=>stopped++,()=>rendered++);
  assert(!panel.hidden && !calls,'no background polling');
  panel.open=true;
  const loading=panel.ontoggle();
  assert(calls===1 && stopped===1,'freeze on open');
  F.reset({swarm_id:'new'},()=>stopped++,()=>rendered++);
  panel.open=true;
  reply({...data,swarm_id:'old'});
  await loading;
  assert(!rendered && !host.children.length,'discard stale data even after reopening');
  const current=panel.ontoggle();
  reply({...data,swarm_id:'new'});
  await current;
  assert(rendered===1 && host.children.length===5,'render local response');
  F.reset({swarm_id:'remote',is_remote:true});
  assert(panel.hidden && !panel.ontoggle && !host.children.length,'disable diagnostics for remote runs');
})());
`)
}
