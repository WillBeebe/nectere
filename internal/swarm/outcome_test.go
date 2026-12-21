package swarm

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nexum/v3/adapter"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestOutcomeScopedDeliveryReceipts(t *testing.T) {
	s := &SwarmSnapshot{SwarmID: "run", CoordinatorConvID: "coord", Status: SwarmStatusActive, BoardSeq: 10}
	good := ExternalEffectRecord{
		EffectID: "raw-registry-id", SwarmID: "run", Namespace: EffectNamespaceRelease,
		Target: "private/registry", Digest: "input", Phase: adapter.EffectPhaseConfirmed,
		Confirmed: true, ConfirmEvidence: "secret confirmation", PayloadSHA256: strings.Repeat("a", 64),
	}
	good.ReceiptHash = lifecycle.ComputeExternalEffectReceiptHash(good)
	bad := good
	bad.Target, bad.EffectID = "private/install", "other"
	box := &SwarmEffectOutbox{swarmID: s.SwarmID,
		manifest: effectManifestPayload{Order: []string{good.EffectID, bad.EffectID}, Effects: map[string]ExternalEffectRecord{good.EffectID: good, bad.EffectID: bad}}}
	m := &Manager{effects: &effectManagerState{outboxes: map[string]*SwarmEffectOutbox{s.SwarmID: box}}}
	stats := ComputeEffectiveTaskStats(s)
	for _, who := range []string{"", "other", "worker"} {
		got := m.OutcomeForCaller(s, stats, who)
		if len(got.Deliveries) > 0 {
			t.Fatalf("unauthorized delivery metadata for %q: %+v", who, got)
		}
	}
	got := m.OutcomeForCaller(s, stats, "coord")
	if len(got.Deliveries) != 2 || got.Deliveries[0].State != "unknown" || got.Deliveries[0].Ref != "" || got.Deliveries[1].State != "observed" ||
		got.Deliveries[1].Required != nil || got.Deliveries[1].Ref != good.ReceiptHash || got.Deliveries[1].InputRef != good.PayloadSHA256 {
		t.Fatalf("incorrect per-attempt states: %+v", got)
	}
	data, _ := json.Marshal(got)
	for _, secret := range []string{"raw-registry-id", "private/", "secret confirmation"} {
		if strings.Contains(string(data), secret) {
			t.Fatalf("leaked %s", secret)
		}
	}
	bad.Phase = adapter.EffectPhaseQuarantined
	box.manifest.Effects[bad.EffectID] = bad
	quarantined := m.OutcomeForCaller(s, stats, "coord")
	if quarantined.ViewToken == got.ViewToken || quarantined.Deliveries[0].State != "quarantined" {
		t.Fatalf("quarantine not visible %+v", quarantined)
	}
	box.closed = true
	if len(m.OutcomeForCaller(s, stats, "coord").Deliveries) != 0 {
		t.Fatal("closed cache must not reopen")
	}
}

func TestOutcomeGatesAndPins(t *testing.T) {
	task := &TaskRecord{Name: "ship", Status: TaskStatusReviewed, ReportHash: "r", GateDeps: []TaskGateDepSpec{{GateID: "go"}}}
	s := &SwarmSnapshot{SwarmID: "run", Status: SwarmStatusActive, Tasks: map[string]*TaskRecord{"ship": task}}
	view := func() Outcome { return BuildOutcome(s, ComputeEffectiveTaskStats(s)) }
	if got := view(); got.Verification != "stale" {
		t.Fatalf("missing gate %+v", got)
	}
	s.Accords = map[string]*AccordRecord{"go": {Phase: nex.AccordPhaseDecided}}
	if got := view(); got.Verification != "reported" {
		t.Fatalf("resolved gate %+v", got)
	}
	task.PendingDeps = []PendingTaskDep{{TaskName: "build", Slot: "output", Outcome: nex.TaskAccepted, Input: "code"}}
	task.PinnedDeps = []nex.TaskDependency{{TaskID: "id", ProtocolID: "p", Head: "h", Slot: "output", Outcome: nex.TaskAccepted, Input: "code", Digest: "d"}}
	s.Tasks["build"] = &TaskRecord{Name: "build", TaskID: "id", ProtocolID: "p", Outcome: nex.TaskAccepted, Status: TaskStatusAccepted, Result: &nex.TaskResult{Head: "h", Artifacts: []nex.TaskArtifact{{Slot: "output", Digest: "d"}}}}
	if !outcomeDependenciesCurrent(s, task) {
		t.Fatal("matching pin")
	}
	s.Tasks["build"].Result.Head = "new"
	if got := view(); got.Verification != "stale" {
		t.Fatalf("changed input %+v", got)
	}
}
