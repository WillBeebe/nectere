package contract

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestContractLargeAcceleratorsAndUTF8NoPanic(t *testing.T) {
	bigAcc := make([]AcceleratorReq, 150)
	for i := range bigAcc {
		bigAcc[i] = AcceleratorReq{Model: fmt.Sprintf("gpu-%03d", i), Count: 1, MinVRAMMiB: 16384}
	}
	bigVec := ResourceVector{CPUMilli: 1000, MemoryMiB: 1024, Accelerators: bigAcc}

	if err := bigVec.Validate(); !errors.Is(err, ErrInvalidProfile) {
		t.Fatalf("expected ErrInvalidProfile for >128 accels, got %v", err)
	}
	if _, err := bigVec.Add(ResourceVector{CPUMilli: 100, MemoryMiB: 100}); !errors.Is(err, ErrInvalidProfile) {
		t.Fatalf("expected ErrInvalidProfile on Add >128 accels, got %v", err)
	}
	if fits, lim := bigVec.FitsIn(bigVec); fits || lim != "accelerator" {
		t.Fatalf("expected fail-closed (false, accelerator), got (%v, %q)", fits, lim)
	}
	if _, err := DerivePoolEnvelope("p1", "inc1", bigVec, bigVec); !errors.Is(err, ErrInvalidEnvelope) {
		t.Fatalf("expected ErrInvalidEnvelope for >128 accels, got %v", err)
	}
	if err := (ExecutionRequest{Vector: bigVec}).Validate(); !errors.Is(err, ErrInvalidProfile) {
		t.Fatalf("expected ErrInvalidProfile on ExecRequest >128 accels, got %v", err)
	}
	if err := (ComputeGrant{GrantedVector: bigVec}).Validate(); !errors.Is(err, ErrInvalidGrant) {
		t.Fatalf("expected ErrInvalidGrant on ComputeGrant >128 accels, got %v", err)
	}

	// Held union >128 entries returns explicit error without panic.
	manyHeld := make([]HeldEntry, 140)
	for i := range manyHeld {
		manyHeld[i] = HeldEntry{ReservationID: fmt.Sprintf("r-%03d", i), OwnerKnown: true, ScopeRecognized: true}
	}
	if _, err := ComputeHeldUnion(manyHeld, nil); !errors.Is(err, ErrInvalidEnvelope) {
		t.Fatalf("expected ErrInvalidEnvelope on >128 held entries, got %v", err)
	}

	// Unclamped >64B invalid UTF-8 on ToBlockerOverlay must not panic.
	bad := strings.Repeat("é", 40) + "\xff"
	obs := CogitoObservation{Blocker: BlockerKind(bad), BlockerReason: ReasonCode(bad)}
	_ = obs.ToBlockerOverlay(ReasonCode(bad), false, true)
}
