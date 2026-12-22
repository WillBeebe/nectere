package fabricaadmit

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
)

func scopedInput(tag string, scopes ...leaseworker.WorkspaceScope) ReserveInput {
	spec := leaseworker.Spec{
		Workspace: "/work", Command: []string{"/bin/true"}, WorkspaceScopes: &scopes,
		CPUPercent: 25, MemoryBytes: 1<<20 + 1, TimeoutSeconds: 60,
	}
	ref := sampleLease(1, tag)
	ref.GrantDigest = spec.Digest(spec.Workspace)
	return ReserveInput{Owner: tag, Lease: ref, Spec: &spec, TTL: 12500 * time.Millisecond, AllocateUnit: true}
}

func grantsSupported() bool {
	_, ok := any(&fabrica.ReserveRequest{}).(interface{ SetGrantsJSON([]byte) error })
	return ok
}

func checkGrants(t *testing.T, v any, want string) string {
	t.Helper()
	reader, ok := v.(interface{ GrantsJSON() ([]byte, error) })
	if !ok {
		t.Fatalf("%T does not expose grants", v)
	}
	raw, err := reader.GrantsJSON()
	if err != nil || string(raw) != want {
		t.Fatalf("%T grants = %s, %v, want %s", v, raw, err, want)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func TestReserveRequestFromSpecWorkspaceScopes(t *testing.T) {
	from := func(s leaseworker.Spec) (fabrica.ReserveRequest, error) {
		return ReserveRequestFromSpec("owner", "id", s, 12500*time.Millisecond, 3, true, 29, nil, nil)
	}
	legacy := scopedInput("legacy")
	legacy.Spec.WorkspaceScopes = nil
	req, err := from(*legacy.Spec)
	if err != nil || req.CPUMilli != 250 || req.MemoryMiB != 2 || req.DurationSeconds != 13 || req.MaxBudget != 29 || !req.Preemptible {
		t.Fatalf("legacy request: %+v, %v", req, err)
	}
	if digest, err := grantsDigest(req); err != nil || digest != "" {
		t.Fatalf("unexpected legacy grants %q, %v", digest, err)
	}
	for _, tc := range []struct {
		name   string
		scopes []leaseworker.WorkspaceScope
		want   string
	}{
		{"nil slice", nil, `{"workspace":[]}`},
		{"empty", []leaseworker.WorkspaceScope{}, `{"workspace":[]}`},
		{"scoped", []leaseworker.WorkspaceScope{
			{Kind: "repo", Path: "/work/src", Access: "read"},
			{Kind: "file", Path: "/work/input", Access: "read"},
			{Kind: "directory", Path: "/work/out", Access: "read_write"},
		}, `{"workspace":[{"kind":"file","path":"/work/input","access":"read"},{"kind":"directory","path":"/work/out","access":"read_write"},{"kind":"repo","path":"/work/src","access":"read"}]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := scopedInput("profile", tc.scopes...)
			req, err := from(*in.Spec)
			if !grantsSupported() {
				if !errors.Is(err, fabrica.ErrInvalidRequest) || req.RequestID != "" {
					t.Fatalf("capacity-only build dropped scopes: %+v, %v", req, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(tc.scopes) > 0 {
				tc.scopes[0].Path = "/changed"
			}
			checkGrants(t, req, tc.want)
		})
	}
}

func newScopedAdmitter(t *testing.T) *Admitter {
	t.Helper()
	if !grantsSupported() {
		t.Skip("requires a grants-capable Fabrica module")
	}
	inv, err := fabrica.LoadInventoryJSON(strings.NewReader(`{"machines":[{
		"id":"host","cpu_milli":1000,"memory_mib":2048,
		"controls":{"cpu":true,"memory":true,"workspace_isolation":true,"model_gate":true,
			"models":[{"model":"exact/v1","max_tokens":250,"max_spend_micros":500}],
			"workspace":[{"kind":"directory","path":"/work","access":"read_write"},
				{"kind":"repo","path":"/private/other","access":"read"}]}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	a, err := Open(filepath.Join(t.TempDir(), "state.json"), inv)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func TestScopedReservationNeedsCapableFabricaAndMachine(t *testing.T) {
	inv := fabrica.Inventory{Machines: []fabrica.Machine{{ID: "plain", CPUMilli: 1000, MemoryMiB: 2048}}}
	a, err := Open(filepath.Join(t.TempDir(), "state.json"), inv)
	if err != nil {
		t.Fatal(err)
	}
	want := fabrica.ErrInvalidRequest
	if grantsSupported() {
		want = fabrica.ErrNoMatchingMachine
	}
	in := scopedInput("restricted")
	if g, err := a.Reserve(in); !errors.Is(err, want) || g.Reservation.ID != "" {
		t.Fatalf("unavailable strict reserve: %+v, %v", g, err)
	}
	plain := ReserveInput{Owner: "plain", Lease: sampleLease(1, "plain"), Request: &fabrica.ReserveRequest{CPUMilli: 100, DurationSeconds: 10}}
	if grants, err := a.ReserveGroup("mixed", []ReserveInput{plain, in}, fabrica.GroupOptions{}); !errors.Is(err, want) || grants != nil {
		t.Fatalf("unavailable strict gang: %+v, %v", grants, err)
	}
	if snap, err := a.Snapshot(); err != nil || snap.ActiveReservations != 0 {
		t.Fatalf("partial admission: %+v, %v", snap, err)
	}
}

func assertNoHostPolicy(t *testing.T, v any) {
	t.Helper()
	wire, err := json.Marshal(v)
	if err != nil || bytes.Contains(wire, []byte(`"controls"`)) || bytes.Contains(wire, []byte("/private/other")) {
		t.Fatalf("host policy in %T: %s, %v", v, wire, err)
	}
}

func TestScopedReservationBindsSpecAcrossRestartReplayAndExtension(t *testing.T) {
	a := newScopedAdmitter(t)
	in := scopedInput("worker", leaseworker.WorkspaceScope{Kind: "file", Path: "/work/data", Access: "read"})
	const want = `{"workspace":[{"kind":"file","path":"/work/data","access":"read"}]}`
	widened := in.Spec.Clone()
	(*widened.WorkspaceScopes)[0].Access = "read_write"
	bad := in
	bad.Spec = &widened
	if _, err := a.Reserve(bad); !errors.Is(err, ErrBindingMismatch) {
		t.Fatalf("accepted new access under old lease: %v", err)
	}
	g, err := a.Reserve(in)
	if err != nil {
		t.Fatal(err)
	}
	if g.Binding.GrantsSHA256 != checkGrants(t, g.Reservation, want) || g.RuntimeGrant.Unit == "" {
		t.Fatalf("missing binding: %+v", g)
	}
	assertNoHostPolicy(t, g)
	snap, err := a.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	assertNoHostPolicy(t, snap)
	a, err = Open(a.StatePath(), fabrica.Inventory{})
	if err != nil {
		t.Fatal(err)
	}
	id, fence := g.Reservation.ID, g.Reservation.FenceToken
	if err := a.Check(id, fence, in.Lease); err != nil {
		t.Fatal(err)
	}
	ext, err := a.Extend(id, fence, in.Lease, 5*time.Second)
	if err != nil || ext.Binding.GrantsSHA256 != g.Binding.GrantsSHA256 || !ext.Reservation.ExpiresAt.Equal(g.Reservation.ExpiresAt.Add(5*time.Second)) {
		t.Fatalf("extend: %+v, %v", ext, err)
	}
	checkGrants(t, ext.Reservation, want)
	replay, err := a.Reserve(in)
	if err != nil || !replay.Reservation.Replayed || replay.RuntimeGrant.Unit != g.RuntimeGrant.Unit || replay.Binding.GrantsSHA256 != g.Binding.GrantsSHA256 || !replay.Reservation.ExpiresAt.Equal(ext.Reservation.ExpiresAt) {
		t.Fatalf("replay: %+v, %v", replay, err)
	}
	checkGrants(t, replay.Reservation, want)
	tr, err := a.Release(id, fence, in.Lease)
	if err != nil || tr.Binding.GrantsSHA256 != g.Binding.GrantsSHA256 {
		t.Fatalf("release: %+v, %v", tr, err)
	}
	assertNoHostPolicy(t, tr)
	if ended, err := a.Reserve(in); !errors.Is(err, fabrica.ErrAlreadyReleased) || ended.RuntimeGrant.Unit != "" {
		t.Fatalf("reissued terminal grant: %+v, %v", ended, err)
	}
}

func TestScopedGroupBindsEveryMemberAndRejectsChangedGrants(t *testing.T) {
	a := newScopedAdmitter(t)
	req := fabrica.ReserveRequest{CPUMilli: 250, MemoryMiB: 2, DurationSeconds: 60}
	setter := any(&req).(interface{ SetGrantsJSON([]byte) error })
	const policy = `{"models":[{"model":"exact/v1","max_tokens":100,"max_spend_micros":300}],"workspace":[]}`
	if err := setter.SetGrantsJSON([]byte(policy)); err != nil {
		t.Fatal(err)
	}
	ins := []ReserveInput{scopedInput("empty"), {Owner: "model", Lease: sampleLease(1, "model"), Request: &req}}
	run := func() ([]Grant, error) { return a.ReserveGroup("scoped-group", ins, fabrica.GroupOptions{}) }
	first, err := run()
	if err != nil || len(first) != 2 {
		t.Fatalf("reserve group: %+v, %v", first, err)
	}
	replay, err := run()
	if err != nil || len(replay) != 2 {
		t.Fatalf("replay group: %+v, %v", replay, err)
	}
	for i, want := range []string{`{"workspace":[]}`, policy} {
		digest := checkGrants(t, first[i].Reservation, want)
		if first[i].Binding.GrantsSHA256 != digest || replay[i].Binding.GrantsSHA256 != digest || !replay[i].Reservation.Replayed || replay[i].Binding.Lease != ins[i].Lease {
			t.Fatalf("group binding %d: %+v", i, replay[i])
		}
		assertNoHostPolicy(t, replay[i])
	}
	if err := setter.SetGrantsJSON([]byte(strings.Replace(policy, "100", "110", 1))); err != nil {
		t.Fatal(err)
	}
	if grants, err := run(); !errors.Is(err, fabrica.ErrRequestConflict) || grants != nil {
		t.Fatalf("changed limits on replay: %+v, %v", grants, err)
	}
	if err := setter.SetGrantsJSON([]byte(policy)); err != nil {
		t.Fatal(err)
	}
	r := first[1].Reservation
	ext, err := a.Extend(r.ID, r.FenceToken, ins[1].Lease, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	checkGrants(t, ext.Reservation, policy)

	// A missing or mismatched policy in the ledger must also block the
	// otherwise valid first member from escaping as a partial replay.
	pl, _, err := a.loadLedgerLocked()
	if err != nil {
		t.Fatal(err)
	}
	b := pl.Bindings[r.ID]
	b.GrantsSHA256 = first[0].Binding.GrantsSHA256
	pl.Bindings[r.ID] = b
	if err := writeJSONAtomic(a.ledgerPath, pl); err != nil {
		t.Fatal(err)
	}
	if grants, err := run(); !errors.Is(err, ErrBindingMismatch) || grants != nil {
		t.Fatalf("replayed mismatched binding: %+v, %v", grants, err)
	}
	ref := ins[1].Lease
	if err := a.Check(r.ID, r.FenceToken, ref); !errors.Is(err, ErrBindingMismatch) {
		t.Fatalf("check accepted mismatched binding: %v", err)
	}
	if _, err := a.Extend(r.ID, r.FenceToken, ref, time.Second); !errors.Is(err, ErrBindingMismatch) {
		t.Fatalf("extended mismatched binding: %v", err)
	}
	if _, err := a.Release(r.ID, r.FenceToken, ref); !errors.Is(err, ErrBindingMismatch) {
		t.Fatalf("settled mismatched binding: %v", err)
	}
	if got, ok, err := a.Get(r.ID); err != nil || !ok || got.Status != fabrica.StatusActive || !got.ExpiresAt.Equal(ext.Reservation.ExpiresAt) {
		t.Fatalf("failed transaction changed reservation: %+v, %v", got, err)
	}
}

func TestScopedPreemptionHidesVictimGrants(t *testing.T) {
	a := newScopedAdmitter(t)
	in := scopedInput("victim", leaseworker.WorkspaceScope{Kind: "directory", Path: "/work/private", Access: "read"})
	in.Preemptible = true
	g, err := a.Reserve(in)
	if err != nil {
		t.Fatal(err)
	}
	urgent, err := a.Reserve(ReserveInput{Owner: "urgent", Lease: sampleLease(1, "urgent"), AllowPreemption: true,
		Request: &fabrica.ReserveRequest{CPUMilli: 1000, Priority: 10, DurationSeconds: 30}})
	if err != nil || len(urgent.Preempted) != 1 || urgent.Preempted[0].ID != g.Reservation.ID {
		t.Fatalf("preemption: %+v, %v", urgent, err)
	}
	wire, err := json.Marshal(urgent)
	if err != nil || bytes.Contains(wire, []byte("/work/private")) {
		t.Fatalf("victim policy in grant: %s, %v", wire, err)
	}
	assertNoHostPolicy(t, urgent)
}
