//go:build darwin || linux

package swarm

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/obligations"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/obligation"
)

func TestObligationClaimAfterRestart(t *testing.T) {
	h := newTestHarness(t)
	f := h.initSwarm("coord-obligations", "Durable work", "Repair before starting new work")
	owner := f.spawn("owner", RoleWorker, "")
	worker := f.spawn("worker", RoleWorker, "")
	f.spawn("other", RoleWorker, "")
	f.spawn("review", RoleVerifier, "")
	tasks := f.tasks(
		CreateTaskRequest{Name: "new_work", Purpose: "Unrelated work", Witnesses: []string{"review"}},
		CreateTaskRequest{Name: "repair", Purpose: "Restore the failed delivery", OwnedPaths: []string{"repair.go"}, Witnesses: []string{"review"}},
	)

	var m obligations.Manifest
	m.Spec.Nonce, m.Spec.Policy = nex.Hash("session"), nex.Hash("verified slots")
	keys := make([]nex.Identity, 3)
	for i := range keys {
		key, err := nex.NewIdentity()
		noErr(t, err, "identity")
		keys[i] = key
		pub, err := key.Public()
		noErr(t, err, "public")
		m.Spec.Members = append(m.Spec.Members, pub)
	}
	m.Spec.Referee = m.Spec.Members[2].ID()
	m.Bindings = []obligations.Binding{
		{Swarm: f.id, Worker: owner.PublicID, Member: m.Spec.Members[0].ID()},
		{Swarm: f.id, Worker: worker.PublicID, Member: m.Spec.Members[1].ID()},
	}
	add := func(actor int, a obligation.Action) string {
		t.Helper()
		e, err := obligation.Sign(m.Spec, m.Entries, m.Head, keys[actor], a)
		noErr(t, err, a.Kind)
		m.Entries = append(m.Entries, e)
		m.Head = e.ID()
		return m.Head
	}
	restart := func() {
		t.Helper()
		path := filepath.Join(t.TempDir(), "manifest.json")
		raw, err := json.Marshal(m)
		noErr(t, err, "manifest")
		noErr(t, os.WriteFile(path, raw, 0600), "stage manifest")
		sum := sha256.Sum256(raw)
		t.Setenv(obligations.PathEnv, path)
		t.Setenv(obligations.PinEnv, hex.EncodeToString(sum[:]))
		h.reopen()
	}
	duty := add(0, obligation.Action{Kind: obligation.Originate, Terms: obligations.Terms(f.id, tasks[1]), Priority: 90})
	add(0, obligation.Action{Kind: obligation.Delegate, Duty: duty, Peer: m.Spec.Members[1].ID()})
	add(1, obligation.Action{Kind: obligation.Accept, Duty: duty})
	add(1, obligation.Action{Kind: obligation.Deliver, Duty: duty, Evidence: nex.Hash("faulty")})
	add(0, obligation.Action{Kind: obligation.Confirm, Duty: duty})
	fail := add(2, obligation.Action{Kind: obligation.Fail, Duty: duty, Evidence: nex.Hash("verification failed")})
	restart()

	claim := func(name, task string) error {
		t.Helper()
		_, err := h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, Assignee: name, TaskName: task, SuppressWake: true})
		return err
	}
	if err := claim("owner", "new_work"); !errors.Is(err, obligation.ErrCapacity) {
		t.Fatalf("unpaid charge did not block assignment: %v", err)
	}
	wantErr(t, claim("other", "repair"), "obligation")
	wantErr(t, claim("worker", "new_work"), "obligation")
	res, err := h.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: owner.ConversationID})
	noErr(t, err, "charged queue")
	wantTrue(t, res.QueueEmpty && !res.Claimed, "charged worker should see no candidates")

	ls, _, err := h.mgr.resolveSwarmAndMember(f.id, worker.ConversationID)
	noErr(t, err, "lookup")
	ls.mu.RLock()
	candidate := h.mgr.findAutoDispatchTaskForWorkerLocked(ls, ls.aggregate.Member("worker"))
	ls.mu.RUnlock()
	wantTrue(t, candidate != nil && candidate.Name == "repair", "auto dispatch chose %v", candidate)
	res, err = h.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: worker.ConversationID, SuppressWake: true})
	noErr(t, err, "eligible queue")
	wantTrue(t, res.Claimed && res.Task.Name == "repair" && res.RemainingReady == 0, "wrong queue result: %+v", res)

	// A coordinator's automatic retry cannot override the reservation or
	// leak a write lease to the charged owner.
	current := f.bind(h.mgr)
	wantTrue(t, len(h.mgr.pathIndex.Snapshot(nil)) > 0, "repair has a write lease")
	current.report("worker", "repair", "attempt")
	current.review("review", "repair", true, "still missing evidence")
	deferred := current.resolve("repair", "reject", "retry", func(r *ResolveTaskRequest) {
		r.AutoReclaim = true
		r.ReassignTo = "owner"
	})
	wantEq(t, deferred.Status, TaskStatusUnclaimed, "ineligible reassignment deferred")
	wantEq(t, len(h.mgr.pathIndex.Snapshot(nil)), 0, "no leaked lease")
	noErr(t, claim("worker", "repair"), "original performer retries with fresh witness selection")

	// Admission must survive both a restart and a denied claim. Neither
	// constitutes a signed loss of capacity or a verified repair.
	h.reopen()
	if err := claim("owner", "new_work"); !errors.Is(err, obligation.ErrCapacity) {
		t.Fatalf("charge lost across restart: %v", err)
	}
	add(2, obligation.Action{Kind: obligation.Forfeit, Duty: fail, Evidence: nex.Hash("slot lost")})
	restart()
	noErr(t, claim("owner", "new_work"), "signed loss frees capacity")
}

func TestObligationLiveReloadWithoutRestart(t *testing.T) {
	h := newTestHarness(t)
	f := h.initSwarm("coord-obligations-sighup", "Live reload", "SIGHUP snapshot advance")
	owner := f.spawn("owner", RoleWorker, "")
	worker := f.spawn("worker", RoleWorker, "")
	f.spawn("review", RoleVerifier, "")
	tasks := f.tasks(
		CreateTaskRequest{Name: "new_work", Purpose: "Unrelated work", Witnesses: []string{"review"}},
		CreateTaskRequest{Name: "repair", Purpose: "Restore the failed delivery", OwnedPaths: []string{"repair.go"}, Witnesses: []string{"review"}},
	)

	var m obligations.Manifest
	m.Spec.Nonce, m.Spec.Policy = nex.Hash("session-sighup"), nex.Hash("verified slots")
	keys := make([]nex.Identity, 3)
	for i := range keys {
		key, err := nex.NewIdentity()
		noErr(t, err, "identity")
		keys[i] = key
		pub, err := key.Public()
		noErr(t, err, "public")
		m.Spec.Members = append(m.Spec.Members, pub)
	}
	m.Spec.Referee = m.Spec.Members[2].ID()
	m.Bindings = []obligations.Binding{
		{Swarm: f.id, Worker: owner.PublicID, Member: m.Spec.Members[0].ID()},
		{Swarm: f.id, Worker: worker.PublicID, Member: m.Spec.Members[1].ID()},
	}
	add := func(actor int, a obligation.Action) string {
		t.Helper()
		e, err := obligation.Sign(m.Spec, m.Entries, m.Head, keys[actor], a)
		noErr(t, err, a.Kind)
		m.Entries = append(m.Entries, e)
		m.Head = e.ID()
		return m.Head
	}

	cfgPath := filepath.Join(t.TempDir(), "obligations-config.json")
	stageConfig := func(cur obligations.Manifest) {
		t.Helper()
		snapPath := filepath.Join(t.TempDir(), "manifest.json")
		pin, err := obligations.Stage(snapPath, cur)
		noErr(t, err, "stage manifest")
		rawCfg, err := json.Marshal(obligations.SnapshotConfig{Path: snapPath, SHA256: pin})
		noErr(t, err, "marshal config")
		noErr(t, os.WriteFile(cfgPath, rawCfg, 0o600), "write config")
	}

	duty := add(0, obligation.Action{Kind: obligation.Originate, Terms: obligations.Terms(f.id, tasks[1]), Priority: 90})
	add(0, obligation.Action{Kind: obligation.Delegate, Duty: duty, Peer: m.Spec.Members[1].ID()})
	add(1, obligation.Action{Kind: obligation.Accept, Duty: duty})
	add(1, obligation.Action{Kind: obligation.Deliver, Duty: duty, Evidence: nex.Hash("faulty")})
	add(0, obligation.Action{Kind: obligation.Confirm, Duty: duty})
	fail := add(2, obligation.Action{Kind: obligation.Fail, Duty: duty, Evidence: nex.Hash("verification failed")})
	chargedSnapshot := m
	chargedSnapshot.Entries = append([]obligation.Entry(nil), m.Entries...)

	stageConfig(chargedSnapshot)
	t.Setenv(obligations.ConfigEnv, cfgPath)
	h.reopen()

	claim := func(name, task string) error {
		t.Helper()
		_, err := h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, Assignee: name, TaskName: task, SuppressWake: true})
		return err
	}
	if err := claim("owner", "new_work"); !errors.Is(err, obligation.ErrCapacity) {
		t.Fatalf("expected initial ErrCapacity, got %v", err)
	}

	// Advance ledger with Forfeit and trigger live ReloadObligations (simulating SIGHUP) WITHOUT reopening Manager.
	add(2, obligation.Action{Kind: obligation.Forfeit, Duty: fail, Evidence: nex.Hash("slot forfeited")})
	stageConfig(m)
	head, changed, err := h.mgr.ReloadObligations()
	noErr(t, err, "ReloadObligations")
	wantTrue(t, changed && head == m.Head, "expected changed=true and head=%s, got changed=%v head=%s", m.Head, changed, head)

	// Owner can now claim without any manager restart.
	noErr(t, claim("owner", "new_work"), "forfeiture via live SIGHUP reload frees capacity")

	// Rollback attempt via ReloadObligations must fail and leave active head intact.
	stageConfig(chargedSnapshot)
	if _, _, err := h.mgr.ReloadObligations(); !errors.Is(err, obligation.ErrStale) {
		t.Fatalf("expected ErrStale on rollback reload, got %v", err)
	}
}
