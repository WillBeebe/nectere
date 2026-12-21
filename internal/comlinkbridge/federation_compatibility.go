package comlinkbridge

// This file is the reader/guard stage. It deliberately contains no journal,
// admission, metadata or operation writer. Keep it in the rollback release
// before enabling the new durable workflow format.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	"net/url"
	"os"
	"path/filepath"

	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
)

// RemoteOperationRecord augments the shared outbox-compatible operation record
// with authenticated transport scope and resumable child/delivery input. It
// contains no private key, runtime handle, mutex, timer or channel.
type RemoteOperationRecord struct {
	state.OperationRecord
	PeerNumber        string          `json:"peer_number"`
	PeerPublicID      string          `json:"peer_public_id,omitempty"`
	Direction         string          `json:"direction"`
	MemberName        string          `json:"member_name,omitempty"`
	NonceKey          string          `json:"nonce_key,omitempty"`
	NonceExpiresAt    string          `json:"nonce_expires_at,omitempty"`
	Frame             json.RawMessage `json:"frame,omitempty"`
	CoordinatorConvID string          `json:"coordinator_conv_id,omitempty"`
}

type FederationDurabilityState struct {
	Compatibility *state.CompatibilityMetadata `json:"compatibility,omitempty"`
	Operations    []RemoteOperationRecord      `json:"operations,omitempty"`
}

func federationCapabilities() state.BinaryCapabilities {
	if os.Getenv(backend.EnvOperationJournal) == "1" {
		return backend.WriterCapabilities()
	}
	return state.ReaderCapabilities()
}

func validateFederationDurability(s FederationDurabilityState, writable bool) error {
	if s.Compatibility == nil {
		if len(s.Operations) != 0 {
			return errors.New("comlinkbridge: operation records have no compatibility metadata")
		}
		return nil
	}
	if err := state.CheckCompatibility(*s.Compatibility, federationCapabilities(), writable); err != nil {
		return fmt.Errorf("comlinkbridge: federation compatibility: %w", err)
	}
	for _, record := range s.Operations {
		if err := state.ValidateOperationRecord(record.OperationRecord); err != nil {
			return fmt.Errorf("comlinkbridge: operation %q: %w", record.OperationID, err)
		}
	}
	return nil
}

// ReadFederationDurability inspects new operation records without creating or
// migrating files. Both backends are inspected so choosing JSON cannot bypass a
// compatibility floor already written to the SQLite authority.
func ReadFederationDurability(dir string) ([]FederationDurabilityState, error) {
	if dir == "" {
		return nil, nil
	}
	var out []FederationDurabilityState
	path := filepath.Join(dir, FederationStateFilename)
	if raw, err := os.ReadFile(path); err == nil {
		var snapshot persistedFederationState
		if err := json.Unmarshal(raw, &snapshot); err != nil {
			return nil, fmt.Errorf("decode federation JSON: %w", err)
		}
		out = append(out, FederationDurabilityState{snapshot.Compatibility, snapshot.Operations})
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	path = filepath.Join(dir, FederationDBFilename)
	if _, err := os.Stat(path); err == nil {
		dsn := (&url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}).String()
		db, err := sql.Open("sqlite", dsn)
		if err != nil {
			return nil, err
		}
		defer db.Close()
		var snapshot FederationDurabilityState
		exists := func(table string) (bool, error) {
			var n int
			err := db.QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?", table).Scan(&n)
			return n != 0, err
		}
		if ok, err := exists("fed_compatibility"); err != nil {
			return nil, err
		} else if ok {
			var raw []byte
			err = db.QueryRow("SELECT metadata_json FROM fed_compatibility WHERE id=1").Scan(&raw)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return nil, err
			}
			if len(raw) > 0 {
				snapshot.Compatibility = new(state.CompatibilityMetadata)
				if err := json.Unmarshal(raw, snapshot.Compatibility); err != nil {
					return nil, err
				}
			}
		}
		if ok, err := exists("fed_operations"); err != nil {
			return nil, err
		} else if ok {
			rows, err := db.Query("SELECT record_json FROM fed_operations ORDER BY operation_id")
			if err != nil {
				return nil, err
			}
			defer rows.Close()
			for rows.Next() {
				var raw []byte
				if err := rows.Scan(&raw); err != nil {
					return nil, err
				}
				var record RemoteOperationRecord
				if err := json.Unmarshal(raw, &record); err != nil {
					return nil, err
				}
				snapshot.Operations = append(snapshot.Operations, record)
			}
			if err := rows.Err(); err != nil {
				return nil, err
			}
		}
		out = append(out, snapshot)
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	for _, snapshot := range out {
		if err := validateFederationDurability(snapshot, false); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func checkFederationWritableCompatibility(dir string) error {
	states, err := ReadFederationDurability(dir)
	if err != nil {
		return err
	}
	for _, snapshot := range states {
		if err := validateFederationDurability(snapshot, true); err != nil {
			return err
		}
	}
	return nil
}

// InitializationError exposes a fail-closed startup/compatibility failure while
// retaining the historical constructor signature.
func (f *PeerSessions) InitializationError() error {
	if f == nil || f.persistence == nil {
		return errors.New("comlinkbridge: federation unavailable")
	}
	return f.persistence.initializationError()
}

// PreflightFederationState validates both federation backends without creating
// or migrating either. Writable startup also verifies the configured rollback
// guard; read-only inspection accepts supported records without enabling writes.
func PreflightFederationState(ctx context.Context, dir string, writable bool) error {
	if writable {
		if _, err := backend.ConfiguredJournal(ctx, dir); err != nil {
			return err
		}
	}
	snapshots, err := ReadFederationDurability(dir)
	if err != nil {
		return err
	}
	for _, snapshot := range snapshots {
		if err := validateFederationDurability(snapshot, writable); err != nil {
			return err
		}
	}
	return nil
}

func checkFederationBackendAuthority(dir, selected string) error {
	if dir == "" || federationStoreBackendFromEnv(selected) != FederationStoreJSON {
		return nil
	}
	if _, err := os.Stat(filepath.Join(dir, FederationDBFilename)); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	snapshots, err := ReadFederationDurability(dir)
	if err != nil {
		return err
	}
	// The reader always appends SQLite last. New-format SQLite is authoritative;
	// an older JSON fallback snapshot cannot be selected to forget its nonces.
	if len(snapshots) > 0 && snapshots[len(snapshots)-1].Compatibility != nil {
		return errors.New("comlinkbridge: durable SQLite authority cannot be switched to JSON without a verified migration")
	}
	return nil
}
func hasFederationDurability(dir string) bool {
	snapshots, err := ReadFederationDurability(dir)
	if err != nil {
		return true
	}
	for _, snapshot := range snapshots {
		if snapshot.Compatibility != nil {
			return true
		}
	}
	return false
}
