package backend

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
)

func testJournalPermit(t *testing.T) *JournalPermit {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("journal locking currently supports Unix hosts")
	}
	raw, err := json.Marshal(state.ReaderCapabilities())
	if err != nil {
		t.Fatal(err)
	}
	script := []byte("#!/bin/sh\n[ \"$1\" = \"--state-compatibility\" ] || exit 9\nprintf '%s\\n' '" + string(raw) + "'\n")
	path := filepath.Join(t.TempDir(), "reader-guard")
	if err := os.WriteFile(path, script, 0700); err != nil {
		t.Fatal(err)
	}
	permit, err := AuthorizeJournal(context.Background(), path, state.OperationDigest(script))
	if err != nil {
		t.Fatal(err)
	}
	return permit
}

func testJournal(t *testing.T) (*OperationJournal, string, []byte, *JournalPermit) {
	t.Helper()
	permit := testJournalPermit(t)
	dir, key := t.TempDir(), bytes.Repeat([]byte{0x31}, 32)
	journal, err := OpenOperationJournal(dir, key, permit)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = journal.Close() })
	return journal, dir, key, permit
}

func TestJournalRolloutRejectsUnverifiedGuardBeforeWrites(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "absent")
	t.Setenv(EnvOperationJournal, "")
	if permit, err := ConfiguredJournal(context.Background(), dir); err != nil || permit != nil {
		t.Fatalf("legacy permit=%v err=%v", permit, err)
	}
	t.Setenv(EnvOperationJournal, "1")
	t.Setenv(EnvRollbackGuardBinary, "")
	t.Setenv(EnvRollbackGuardSHA256, "")
	if _, err := ConfiguredJournal(context.Background(), dir); !errors.Is(err, ErrJournalDisabled) {
		t.Fatalf("missing guard accepted: %v", err)
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("preflight created state: %v", err)
	}
	path := filepath.Join(t.TempDir(), "old-reader")
	script := []byte("#!/bin/sh\nprintf '%s\\n' '{\"reader_version\":0,\"writer_version\":0,\"rollback_epoch\":0,\"release\":\"unguarded\"}'\n")
	if err := os.WriteFile(path, script, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := AuthorizeJournal(context.Background(), path, strings.Repeat("0", 64)); !errors.Is(err, ErrJournalDisabled) {
		t.Fatalf("digest mismatch accepted: %v", err)
	}
	if _, err := AuthorizeJournal(context.Background(), path, state.OperationDigest(script)); !errors.Is(err, state.ErrIncompatibleState) {
		t.Fatalf("old reader accepted: %v", err)
	}
	if _, err := OpenOperationJournal(dir, bytes.Repeat([]byte{1}, 32), &JournalPermit{}); !errors.Is(err, ErrJournalDisabled) {
		t.Fatalf("forged zero permit accepted: %v", err)
	}
}

func TestJournalExclusiveOwnerCASAndRestart(t *testing.T) {
	j, dir, key, permit := testJournal(t)
	if _, err := OpenOperationJournal(dir, key, permit); err == nil {
		t.Fatal("second journal owner admitted")
	}
	record := readerRecord()
	record.Phase, record.Revision = state.OperationIntended, 1
	payload := []byte("immutable claim inputs with public identities only")
	hash, err := j.PutPayload(record.SwarmID, payload)
	if err != nil {
		t.Fatal(err)
	}
	record.PayloadHash, record.StagingRefs = hash, []string{hash}
	created, err := j.Begin(record)
	if err != nil {
		t.Fatal(err)
	}
	if again, err := j.Begin(record); err != nil || again.Revision != 1 {
		t.Fatalf("duplicate intended = %+v %v", again, err)
	}
	conflict := state.CloneOperationRecord(record)
	conflict.ExpectedGeneration++
	if _, err := j.Begin(conflict); !errors.Is(err, state.ErrOperationConflict) {
		t.Fatalf("conflicting duplicate accepted: %v", err)
	}
	var wg sync.WaitGroup
	results := make(chan error, 2)
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			next := state.CloneOperationRecord(created)
			next.Revision++
			next.Phase = state.OperationDispatching
			_, err := j.Advance(next, 1)
			results <- err
		}()
	}
	wg.Wait()
	close(results)
	passed, conflicted := 0, 0
	for err := range results {
		if err == nil {
			passed++
		} else if errors.Is(err, state.ErrOperationConflict) {
			conflicted++
		} else {
			t.Fatal(err)
		}
	}
	if passed != 1 || conflicted != 1 {
		t.Fatalf("CAS passed=%d conflicted=%d", passed, conflicted)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenOperationJournal(dir, key, permit)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	got, err := reopened.Get(record.SwarmID, record.OperationID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Phase != state.OperationDispatching || got.Revision != 2 {
		t.Fatalf("lost attempted identity: %+v", got)
	}
	gotPayload, err := reopened.ReadPayload(record.SwarmID, hash)
	if err != nil || !bytes.Equal(gotPayload, payload) {
		t.Fatalf("payload=%q err=%v", gotPayload, err)
	}
	raw, err := os.ReadFile(reopened.payloadPath(record.SwarmID, hash))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, payload) {
		t.Fatal("journal payload written in plaintext")
	}
	if err := Preflight(dir, state.ReaderCapabilities(), true); !errors.Is(err, state.ErrIncompatibleState) {
		t.Fatalf("disabling writer admitted legacy mutations: %v", err)
	}
}

func TestJournalFailedRequiredCheckpointsNeverReportSuccess(t *testing.T) {
	for _, point := range []string{"initial", "before-attempt", "after-receipt-publication"} {
		t.Run(point, func(t *testing.T) {
			j, dir, key, permit := testJournal(t)
			record := readerRecord()
			record.Phase, record.Revision = state.OperationIntended, 1
			if point != "initial" {
				var err error
				record, err = j.Begin(record)
				if err != nil {
					t.Fatal(err)
				}
			}
			if point == "after-receipt-publication" {
				record.Revision++
				record.Phase = state.OperationDispatching
				var err error
				record, err = j.Advance(record, 1)
				if err != nil {
					t.Fatal(err)
				}
			}
			j.replace = func(path string, raw []byte) error {
				if point == "after-receipt-publication" {
					if err := replaceOperationFile(path, raw); err != nil {
						return err
					}
					return ErrJournalDurabilityUnknown
				}
				return os.ErrPermission
			}
			var err error
			if point == "initial" {
				_, err = j.Begin(record)
			} else {
				expected := record.Revision
				record.Revision++
				record.Phase = state.OperationDispatching
				if point == "after-receipt-publication" {
					record.LastVerifiedReceipt = []byte("signed receipt bytes\n")
					record.ReceiptHash = state.OperationDigest(record.LastVerifiedReceipt)
					record.CompletedStages = []string{"commitment"}
				}
				_, err = j.Advance(record, expected)
			}
			if err == nil {
				t.Fatal("failed durability checkpoint acknowledged success")
			}
			if point == "after-receipt-publication" && !errors.Is(err, ErrJournalDurabilityUnknown) {
				t.Fatalf("uncertain publication misclassified: %v", err)
			}
			if err := j.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := OpenOperationJournal(dir, key, permit)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			got, err := reopened.Get(record.SwarmID, record.OperationID)
			switch point {
			case "initial":
				if !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("failed initial checkpoint persisted: %v", err)
				}
			case "before-attempt":
				if err != nil || got.Phase != state.OperationIntended {
					t.Fatalf("undispatched checkpoint=%+v err=%v", got, err)
				}
			case "after-receipt-publication":
				if err != nil || got.Phase != state.OperationDispatching || got.ReceiptHash != record.ReceiptHash {
					t.Fatalf("recovery lost receipt checkpoint: %+v %v", got, err)
				}
			}
		})
	}
}

func TestJournalUnknownCannotDispatchAgainOrLoseReceipt(t *testing.T) {
	j, _, _, _ := testJournal(t)
	record := readerRecord()
	record.Revision, record.Phase = 1, state.OperationIntended
	record, err := j.Begin(record)
	if err != nil {
		t.Fatal(err)
	}
	record.Revision++
	record.Phase = state.OperationDispatching
	record, err = j.Advance(record, 1)
	if err != nil {
		t.Fatal(err)
	}
	record.Revision++
	record.Phase, record.Reason = state.OperationUnknown, "commitment response lost"
	record.LastVerifiedReceipt = []byte("partial verified receipt")
	record.ReceiptHash = state.OperationDigest(record.LastVerifiedReceipt)
	record, err = j.Advance(record, 2)
	if err != nil {
		t.Fatal(err)
	}
	next := state.CloneOperationRecord(record)
	next.Revision++
	next.UpdatedAt = next.UpdatedAt.Add(time.Second)
	next.Phase = state.OperationDispatching
	if _, err := j.Advance(next, record.Revision); !errors.Is(err, state.ErrOperationConflict) {
		t.Fatalf("blind retry accepted: %v", err)
	}
	next.Phase, next.LastVerifiedReceipt, next.ReceiptHash = state.OperationUnknown, nil, ""
	if _, err := j.Advance(next, record.Revision); !errors.Is(err, state.ErrOperationConflict) {
		t.Fatalf("last verified receipt discarded: %v", err)
	}
}
