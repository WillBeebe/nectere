package backend

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
)

func readerMetadata(t *testing.T, dir string) {
	t.Helper()
	metadata := state.CompatibilityMetadata{FormatVersion: 1, MinimumReader: 1, MinimumWriter: 1, MinimumRollbackEpoch: 1, MinimumRollbackRelease: state.ReaderRelease}
	raw, err := json.Marshal(metadata)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, CompatibilityFile), raw, 0600); err != nil {
		t.Fatal(err)
	}
}

func readerRecord() state.OperationRecord {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	return state.OperationRecord{FormatVersion: 1, OperationID: "op/with/path", Revision: 2, Kind: "task.claim",
		Phase: state.OperationDispatching, Actor: "worker", FenceOwner: "owner", RootSwarmID: "root", SwarmID: "child",
		TaskName: "task", ExpectedGeneration: 7, PayloadHash: state.OperationDigest([]byte("input")), CreatedAt: now, UpdatedAt: now}
}

// Fixture-only encoding: the reader-only release has no production journal writer.
func seedReaderRecord(t *testing.T, reader *OperationJournalReader, record state.OperationRecord) string {
	t.Helper()
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	nonce := make([]byte, reader.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		t.Fatal(err)
	}
	envelope := operationEnvelope{FormatVersion: 1, SwarmID: record.SwarmID, OperationID: record.OperationID, Nonce: nonce,
		Ciphertext: reader.aead.Seal(nil, nonce, raw, operationAAD(record.SwarmID, record.OperationID))}
	encoded, err := json.Marshal(envelope)
	if err != nil {
		t.Fatal(err)
	}
	path := reader.recordPath(record.SwarmID, record.OperationID)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, encoded, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestPreflightIsReadOnlyAndFailsClosed(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "absent")
	if err := Preflight(dir, state.ReaderCapabilities(), true); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("legacy preflight created directory: %v", err)
	}
	for _, raw := range []string{"", "null", "{", `{"format_version":99}`, `{} {}`, `{"unknown":true}`} {
		t.Run(raw, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, CompatibilityFile), []byte(raw), 0600); err != nil {
				t.Fatal(err)
			}
			if err := Preflight(dir, state.ReaderCapabilities(), true); !errors.Is(err, state.ErrIncompatibleState) {
				t.Fatalf("malformed metadata accepted: %v", err)
			}
		})
	}
	dir = t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, CompatibilityFile), 0700); err != nil {
		t.Fatal(err)
	}
	if err := Preflight(dir, state.ReaderCapabilities(), true); err == nil {
		t.Fatal("unreadable metadata treated as absent")
	}
	dir = t.TempDir()
	readerMetadata(t, dir)
	if err := Preflight(dir, state.ReaderCapabilities(), false); err != nil {
		t.Fatal(err)
	}
	if err := Preflight(dir, state.ReaderCapabilities(), true); !errors.Is(err, state.ErrIncompatibleState) {
		t.Fatalf("reader-only release admitted new writes: %v", err)
	}
	if err := Preflight(dir, state.BinaryCapabilities{}, false); !errors.Is(err, state.ErrIncompatibleState) {
		t.Fatalf("unguarded downgrade accepted: %v", err)
	}
}

func TestOperationJournalReaderAuthenticatesNamespacesAndPendingRecords(t *testing.T) {
	dir := t.TempDir()
	readerMetadata(t, dir)
	key := bytes.Repeat([]byte{0x41}, 32)
	reader, err := OpenOperationJournalReader(dir, key)
	if err != nil {
		t.Fatal(err)
	}
	record := readerRecord()
	path := seedReaderRecord(t, reader, record)
	got, err := reader.Get(record.SwarmID, record.OperationID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Phase != state.OperationDispatching || got.ExpectedGeneration != 7 {
		t.Fatalf("lost pending fence: %+v", got)
	}
	all, err := reader.ListAll()
	if err != nil || len(all) != 1 || all[0].SwarmID != record.SwarmID {
		t.Fatalf("all scopes=%v err=%v", all, err)
	}
	ids, err := reader.SwarmIDs()
	if err != nil || len(ids) != 1 || ids[0] != record.SwarmID {
		t.Fatalf("swarm IDs=%v err=%v", ids, err)
	}
	list, err := reader.List(record.SwarmID)
	if err != nil || len(list) != 1 {
		t.Fatalf("list=%v err=%v", list, err)
	}
	wrongKey, err := OpenOperationJournalReader(dir, bytes.Repeat([]byte{0x42}, 32))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wrongKey.Get(record.SwarmID, record.OperationID); !errors.Is(err, state.ErrInvalidOperation) {
		t.Fatalf("wrong key accepted: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	otherPath := reader.recordPath("other-swarm", record.OperationID)
	if err := os.MkdirAll(filepath.Dir(otherPath), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(otherPath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.Get("other-swarm", record.OperationID); !errors.Is(err, state.ErrInvalidOperation) {
		t.Fatalf("cross-swarm substitution accepted: %v", err)
	}
	if _, err := reader.ListAll(); !errors.Is(err, state.ErrInvalidOperation) {
		t.Fatalf("unauthenticated scope silently accepted: %v", err)
	}
	if err := os.WriteFile(path, raw[:len(raw)/2], 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.List(record.SwarmID); err == nil {
		t.Fatal("truncated pending record was silently omitted")
	}
}

func TestOperationJournalReaderRequiresMarkerAndRejectsFutureRecord(t *testing.T) {
	dir := t.TempDir()
	readerMetadata(t, dir)
	reader, err := OpenOperationJournalReader(dir, bytes.Repeat([]byte{1}, 32))
	if err != nil {
		t.Fatal(err)
	}
	record := readerRecord()
	record.FormatVersion++
	seedReaderRecord(t, reader, record)
	if _, err := reader.List(record.SwarmID); !errors.Is(err, state.ErrInvalidOperation) {
		t.Fatalf("future record accepted: %v", err)
	}
	if err := os.Remove(filepath.Join(dir, CompatibilityFile)); err != nil {
		t.Fatal(err)
	}
	if err := Preflight(dir, state.ReaderCapabilities(), true); !errors.Is(err, state.ErrIncompatibleState) {
		t.Fatalf("orphan new records admitted without marker: %v", err)
	}
}
