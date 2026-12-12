package state

import (
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func testOperation() OperationRecord {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	return OperationRecord{FormatVersion: OperationFormatVersion, OperationID: "claim-1", Revision: 1,
		Kind: "task.claim", Phase: OperationIntended, Actor: "worker", FenceOwner: "owner-1",
		RootSwarmID: "root", SwarmID: "child", TaskName: "task", ExpectedGeneration: 3,
		PayloadHash: OperationDigest([]byte("immutable-input")), CreatedAt: now, UpdatedAt: now}
}

func TestOperationReaderRejectsUnsupportedAndCorruptBindings(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*OperationRecord)
	}{
		{"future version", func(r *OperationRecord) { r.FormatVersion++ }},
		{"zero revision", func(r *OperationRecord) { r.Revision = 0 }},
		{"missing scope", func(r *OperationRecord) { r.SwarmID = "" }},
		{"missing payload", func(r *OperationRecord) { r.PayloadHash = "" }},
		{"unknown phase", func(r *OperationRecord) { r.Phase = "future" }},
		{"confirmation without receipt", func(r *OperationRecord) { r.Phase = OperationConfirmed }},
		{"receipt tampering", func(r *OperationRecord) {
			r.LastVerifiedReceipt = json.RawMessage(`{"head":"wrong"}`)
			r.ReceiptHash = OperationDigest([]byte(`{"head":"signed"}`))
		}},
		{"unknown without reason", func(r *OperationRecord) { r.Phase = OperationUnknown }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			record := testOperation()
			tc.mutate(&record)
			raw, err := json.Marshal(record)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := DecodeOperationRecord(raw); !errors.Is(err, ErrInvalidOperation) {
				t.Fatalf("error = %v", err)
			}
		})
	}
}

func TestOperationReaderPreservesReceiptBytesAndDetachesValues(t *testing.T) {
	record := testOperation()
	record.Phase = OperationConfirmed
	record.LastVerifiedReceipt = []byte("{\n  \"head\": \"signed\", \"generation\": 3\n}\n")
	record.ReceiptHash = OperationDigest(record.LastVerifiedReceipt)
	record.AllocationIDs = []string{"lease-1"}
	record.StagingRefs = []string{"artifact-1"}
	record.CompletedStages = []string{"commitment"}
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeOperationRecord(raw)
	if err != nil {
		t.Fatal(err)
	}
	if string(decoded.LastVerifiedReceipt) != string(record.LastVerifiedReceipt) {
		t.Fatal("reader changed receipt bytes")
	}
	copy := CloneOperationRecord(decoded)
	copy.AllocationIDs[0], copy.StagingRefs[0], copy.CompletedStages[0], copy.LastVerifiedReceipt[0] = "changed", "changed", "changed", '['
	if decoded.AllocationIDs[0] != "lease-1" || decoded.StagingRefs[0] != "artifact-1" || decoded.CompletedStages[0] != "commitment" || decoded.LastVerifiedReceipt[0] != '{' {
		t.Fatal("clone aliases durable record")
	}
}

func TestCompatibilityReaderReleaseAndDowngradeFloor(t *testing.T) {
	meta := CompatibilityMetadata{FormatVersion: 1, MinimumReader: 1, MinimumWriter: 1, MinimumRollbackEpoch: ReaderRollbackEpoch, MinimumRollbackRelease: ReaderRelease}
	if err := CheckCompatibility(meta, ReaderCapabilities(), false); err != nil {
		t.Fatal(err)
	}
	if err := CheckCompatibility(meta, ReaderCapabilities(), true); !errors.Is(err, ErrIncompatibleState) {
		t.Fatalf("reader release allowed unsafe writes: %v", err)
	}
	if err := CheckCompatibility(meta, BinaryCapabilities{Release: "unguarded-old-binary"}, false); !errors.Is(err, ErrIncompatibleState) {
		t.Fatalf("unguarded downgrade passed: %v", err)
	}
	writer := ReaderCapabilities()
	writer.WriterVersion = 1
	if err := CheckCompatibility(meta, writer, true); err != nil {
		t.Fatal(err)
	}
	meta.MinimumReader = 2
	if err := CheckCompatibility(meta, writer, false); !errors.Is(err, ErrIncompatibleState) {
		t.Fatalf("future reader version accepted: %v", err)
	}
}
