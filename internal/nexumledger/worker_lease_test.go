package nexumledger

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

func TestWorkerGrantBindsClaimCompletionAndHandoff(t *testing.T) {
	l, err := OpenRunLedger(t.TempDir(), "worker-run", "", "", "", make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	grant := nex.Hash("rendered worker policy and workspace")
	claim := func(g string) (*ActiveAttempt, error) {
		return l.RegisterAndClaimWorkerTask("build", "build sources", "exit zero", nil, nil, 0, g, time.Minute)
	}
	for _, invalid := range []string{"", strings.Repeat("g", 64), strings.ToUpper(grant)} {
		if _, err := claim(invalid); err == nil {
			t.Errorf("accepted malformed grant %q", invalid)
		}
	}
	a, err := claim(grant)
	if err != nil {
		t.Fatal(err)
	}
	if a.Task.SpecificationHash != grant || a.ClaimV3.ProtocolID != a.Spec.ProtocolID {
		t.Fatal("worker grant missing from signed task or protocol")
	}
	if err := l.CheckWorkerLease(a, grant); err != nil {
		t.Fatal(err)
	}
	if err := l.CheckWorkerLease(a, nex.Hash("different grant")); err == nil {
		t.Fatal("accepted substituted grant")
	}
	for _, change := range []func(*ActiveAttempt){
		func(b *ActiveAttempt) { b.ClaimSig = make([]byte, len(b.ClaimSig)) },
		func(b *ActiveAttempt) { b.Lease.Generation++ },
		func(b *ActiveAttempt) { b.Lease.WorkerID = l.planner.public.ID() },
		func(b *ActiveAttempt) { b.WorkByHeight++ },
		func(b *ActiveAttempt) { b.Spec.Nonce += "-tamper" },
		func(b *ActiveAttempt) { b.Claim.LeaseUntilHeight++ },
		func(b *ActiveAttempt) { b.NodeID = "other" },
		func(b *ActiveAttempt) { b.WorkerDeadline = b.WorkerDeadline.Add(time.Minute) },
	} {
		b := *a
		change(&b)
		if err := l.CheckWorkerLease(&b, grant); err == nil {
			t.Fatal("accepted tampered attempt")
		}
	}
	if _, err := l.CompleteAttempt(a, nex.TaskAccepted, "done", "", nil); err == nil {
		t.Fatal("ordinary completion bypassed worker fence")
	}
	complete := func(ctx context.Context) (*FinalizedNode, error) {
		return l.CompleteWorkerAttempt(ctx, a, grant, nex.TaskAccepted, "done", "", nil)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := complete(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled completion: %v", err)
	}
	fin, err := complete(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := l.CheckWorkerLease(a, grant); !errors.Is(err, nex.ErrTaskStale) {
		t.Fatalf("terminal lease: %v", err)
	}
	if err := VerifyWorkerHandoff(*fin, grant, "done"); err != nil {
		t.Fatal(err)
	}
	if err := VerifyWorkerHandoff(*fin, nex.Hash("other"), "done"); err == nil {
		t.Fatal("rehydrated under different grant")
	}
	if err := VerifyWorkerHandoff(*fin, grant, "changed"); err == nil {
		t.Fatal("rehydrated changed content")
	}
	fin.WorkerDeadline = fin.WorkerDeadline.Add(time.Nanosecond)
	if err := VerifyWorkerHandoff(*fin, grant, "done"); err == nil {
		t.Fatal("rehydrated a receipt with a substituted cutoff")
	}
}

func TestWorkerLeaseCannotBackdateWorkOrPublishAfterReplacement(t *testing.T) {
	l, err := OpenRunLedger(t.TempDir(), "worker-retry", "", "", "", make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	grant := nex.Hash("worker grant")
	claim := func(g uint64) *ActiveAttempt {
		a, err := l.RegisterAndClaimWorkerTask("build", "build", "pass", nil, nil, g, grant, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	old := claim(0)
	// Other ledger transitions may have advanced the authoritative height.
	l.height = old.WorkByHeight
	publish := func(a *ActiveAttempt) error {
		_, err := l.CompleteWorkerAttempt(t.Context(), a, grant, nex.TaskAccepted, "output", "", nil)
		return err
	}
	if err := publish(old); !errors.Is(err, nex.ErrTaskStale) {
		t.Fatalf("backdated publication: %v", err)
	}
	l.height = old.Lease.LeaseUntilHeight
	current := claim(1)
	if err := l.CheckWorkerLease(old, grant); !errors.Is(err, nex.ErrTaskStale) {
		t.Fatalf("superseded lease: %v", err)
	}
	if err := publish(old); !errors.Is(err, nex.ErrTaskStale) {
		t.Fatalf("superseded publication: %v", err)
	}
	// A rejected attempt can be immediately superseded while its nominal
	// lease height is still in the future. The former holder must be fenced.
	if _, err := l.CompleteAttempt(current, nex.TaskRejected, "", "terminated", nil); err != nil {
		t.Fatal(err)
	}
	replacement := claim(2)
	if l.height >= current.WorkByHeight {
		t.Fatal("test requires an unexpired superseded lease")
	}
	if err := publish(current); !errors.Is(err, nex.ErrTaskStale) {
		t.Fatalf("publication by superseded, unexpired holder: %v", err)
	}
	if err := publish(replacement); err != nil {
		t.Fatal(err)
	}
}

func TestWorkerDeadlineCannotBeExtendedOrReplayed(t *testing.T) {
	l, err := OpenRunLedger(t.TempDir(), "deadline", "", "", "", make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	grant := nex.Hash("worker policy")
	claim := func(generation uint64, ttl time.Duration) (*ActiveAttempt, error) {
		return l.RegisterAndClaimWorkerTask("job", "run", "pass", nil, nil, generation, grant, ttl)
	}
	if _, err := claim(0, 0); err == nil {
		t.Fatal("issued a zero-duration worker lease")
	}
	a, err := claim(0, time.Nanosecond)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.CheckWorkerLease(a, grant); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expired lease check: %v", err)
	}
	publish := func(a *ActiveAttempt) error {
		_, err := l.CompleteWorkerAttempt(t.Context(), a, grant, nex.TaskAccepted, "output", "", nil)
		return err
	}
	if err := publish(a); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expired publication: %v", err)
	}
	copy := *a
	copy.WorkerDeadline = time.Now().Add(time.Hour)
	if err := publish(&copy); !errors.Is(err, nex.ErrTaskStale) {
		t.Fatalf("altered deadline accepted: %v", err)
	}
	if _, err := l.CompleteAttempt(a, nex.TaskRejected, "", "timeout", nil); err != nil {
		t.Fatalf("releasing expired wall grant: %v", err)
	}
	retry, err := claim(1, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if !retry.WorkerDeadline.After(a.WorkerDeadline) || retry.Task.ID() != a.Task.ID() {
		t.Fatal("retry changed the task or reused the expired cutoff")
	}
	if err := publish(retry); err != nil {
		t.Fatal(err)
	}
}
