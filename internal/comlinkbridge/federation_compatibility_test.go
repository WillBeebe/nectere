package comlinkbridge

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
)

func readerFederationFixture(t *testing.T, dir, backend string, minimumReader int) FederationDurabilityState {
	t.Helper()
	now := time.Now().UTC()
	frame := json.RawMessage(`{"nectere_op":"child_swarm_dispatch","child_swarm_id":"child"}`)
	data := FederationDurabilityState{
		Compatibility: &state.CompatibilityMetadata{FormatVersion: 1, MinimumReader: minimumReader, MinimumWriter: 1, MinimumRollbackEpoch: 1, MinimumRollbackRelease: state.ReaderRelease},
		Operations: []RemoteOperationRecord{{OperationRecord: state.OperationRecord{
			FormatVersion: 1, OperationID: "remote-child", Revision: 1, Kind: OpChildSwarmDispatch, Phase: state.OperationUnknown,
			Actor: "parent-pub", FenceOwner: "daemon", RootSwarmID: "root", SwarmID: "parent", ChildSwarmID: "child", PayloadHash: state.OperationDigest(frame),
			CreatedAt: now, UpdatedAt: now, Reason: "acceptance acknowledgement was lost",
		}, PeerNumber: "parent", Direction: "inbound", Frame: frame}},
	}
	if backend == FederationStoreJSON {
		raw, err := json.Marshal(persistedFederationState{Version: 1, Compatibility: data.Compatibility, Operations: data.Operations})
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(dir, FederationStateFilename), raw, 0600); err != nil {
			t.Fatal(err)
		}
		return data
	}
	db, err := sql.Open("sqlite", filepath.Join(dir, FederationDBFilename))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec(`CREATE TABLE fed_compatibility(id INTEGER PRIMARY KEY, metadata_json BLOB NOT NULL); CREATE TABLE fed_operations(operation_id TEXT PRIMARY KEY,record_json BLOB NOT NULL);`); err != nil {
		t.Fatal(err)
	}
	meta, _ := json.Marshal(data.Compatibility)
	op, _ := json.Marshal(data.Operations[0])
	if _, err = db.Exec("INSERT INTO fed_compatibility VALUES(1,?)", meta); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("INSERT INTO fed_operations VALUES(?,?)", data.Operations[0].OperationID, op); err != nil {
		t.Fatal(err)
	}
	return data
}

func TestFederationReaderInspectsOperationsButBlocksLegacyAdmission(t *testing.T) {
	for _, backend := range []string{FederationStoreJSON, FederationStoreSQLite} {
		t.Run(backend, func(t *testing.T) {
			dir := t.TempDir()
			want := readerFederationFixture(t, dir, backend, 1)
			got, err := ReadFederationDurability(dir)
			if err != nil || len(got) != 1 || len(got[0].Operations) != 1 || got[0].Operations[0].OperationID != want.Operations[0].OperationID {
				t.Fatalf("inspect: %+v %v", got, err)
			}
			// Selecting JSON must not bypass a floor in the SQLite authority.
			bridge := NewFederationBridgeWithOptions(nil, nil, FederationOptions{DataDir: dir, StoreBackend: FederationStoreJSON})
			defer bridge.Close()
			if !errors.Is(bridge.InitializationError(), state.ErrIncompatibleState) {
				t.Fatalf("reader admitted writes: %v", bridge.InitializationError())
			}
			bridge.StartBackground(context.Background())
			if bridge.bgCancel != nil {
				t.Fatal("blocked reader started delivery background")
			}
			if !bridge.CheckAndRecordGrantNonce("new-nonce", time.Now().Add(time.Hour), time.Now()) {
				t.Fatal("blocked reader admitted nonce")
			}
			if _, err := os.Stat(filepath.Join(dir, FederationDaemonKeyFilename)); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("blocked startup changed daemon identity")
			}
			again, err := ReadFederationDurability(dir)
			if err != nil || len(again) != 1 || len(again[0].Operations) != 1 || again[0].Operations[0].Revision != 1 {
				t.Fatalf("reader changed operation: %+v %v", again, err)
			}
		})
	}
}

func TestFederationReaderRejectsUnsupportedFormatWithoutFallback(t *testing.T) {
	for _, backend := range []string{FederationStoreJSON, FederationStoreSQLite} {
		t.Run(backend, func(t *testing.T) {
			dir := t.TempDir()
			readerFederationFixture(t, dir, backend, 2)
			if _, err := ReadFederationDurability(dir); !errors.Is(err, state.ErrIncompatibleState) {
				t.Fatalf("future reader accepted: %v", err)
			}
			bridge := NewFederationBridgeWithOptions(nil, nil, FederationOptions{DataDir: dir, StoreBackend: backend})
			defer bridge.Close()
			if !errors.Is(bridge.InitializationError(), state.ErrIncompatibleState) {
				t.Fatalf("startup fell back: %v", bridge.InitializationError())
			}
			if _, err := newSQLFederationStore(filepath.Join(dir, FederationDBFilename), filepath.Join(dir, FederationStateFilename)); !errors.Is(err, state.ErrIncompatibleState) {
				t.Fatalf("store open bypassed floor: %v", err)
			}
		})
	}
}

func TestFederationReaderDoesNotEnableNewFormatWriter(t *testing.T) {
	dir := t.TempDir()
	bridge := NewFederationBridgeWithOptions(nil, nil, FederationOptions{DataDir: dir, StoreBackend: FederationStoreSQLite})
	if err := bridge.InitializationError(); err != nil {
		t.Fatal(err)
	}
	if bridge.CheckAndRecordGrantNonce("legacy", time.Now().Add(time.Hour), time.Now()) {
		t.Fatal("legacy operation unexpectedly blocked")
	}
	bridge.Close()
	states, err := ReadFederationDurability(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, snapshot := range states {
		if snapshot.Compatibility != nil || len(snapshot.Operations) != 0 {
			t.Fatal("reader stage enabled new-format writes")
		}
	}
}
