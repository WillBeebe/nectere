package comlinkbridge

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
)

func saveRemoteJournalTx(tx *sql.Tx, s persistedFederationState) error {
	if s.Compatibility == nil {
		return nil
	}
	if err := validateFederationDurability(FederationDurabilityState{s.Compatibility, s.Operations}, true); err != nil {
		return err
	}
	if _, err := tx.Exec(`CREATE TABLE IF NOT EXISTS fed_compatibility(id INTEGER PRIMARY KEY,metadata_json BLOB NOT NULL); CREATE TABLE IF NOT EXISTS fed_operations(operation_id TEXT PRIMARY KEY,record_json BLOB NOT NULL);`); err != nil {
		return err
	}
	var metadataRows int
	if err := tx.QueryRow("SELECT COUNT(*) FROM fed_compatibility WHERE id=1").Scan(&metadataRows); err != nil {
		return err
	}
	raw, err := json.Marshal(s.Compatibility)
	if err != nil {
		return err
	}
	if _, err = tx.Exec(`INSERT INTO fed_compatibility(id,metadata_json) VALUES(1,?) ON CONFLICT(id) DO NOTHING`, raw); err != nil {
		return err
	}
	var currentMetadata []byte
	if err := tx.QueryRow("SELECT metadata_json FROM fed_compatibility WHERE id=1").Scan(&currentMetadata); err != nil {
		return err
	}
	var meta state.CompatibilityMetadata
	if err := json.Unmarshal(currentMetadata, &meta); err != nil {
		return err
	}
	if err := state.CheckCompatibility(meta, federationCapabilities(), true); err != nil {
		return err
	}
	for _, r := range s.Operations {
		var previous []byte
		queryErr := tx.QueryRow("SELECT record_json FROM fed_operations WHERE operation_id=?", r.OperationID).Scan(&previous)
		if queryErr != nil && !errors.Is(queryErr, sql.ErrNoRows) {
			return queryErr
		}
		raw, err = json.Marshal(r)
		if err != nil {
			return err
		}
		if queryErr == nil {
			var prev RemoteOperationRecord
			if err := json.Unmarshal(previous, &prev); err != nil {
				return err
			}
			if prev.Revision == r.Revision {
				if !bytes.Equal(previous, raw) {
					return state.ErrOperationConflict
				}
				continue
			}
			if prev.Revision+1 != r.Revision {
				return state.ErrOperationConflict
			}
		} else {
			if r.Revision != 1 && metadataRows != 0 {
				return state.ErrOperationConflict
			}
			if r.NonceKey != "" {
				var count int
				if err := tx.QueryRow("SELECT COUNT(*) FROM fed_nonces WHERE nonce_key=?", r.NonceKey).Scan(&count); err != nil {
					return err
				}
				if count != 0 {
					return ErrRemoteOperationConflict
				}
			}
		}
		raw, err = json.Marshal(r)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(`INSERT INTO fed_operations(operation_id,record_json) VALUES(?,?) ON CONFLICT(operation_id) DO UPDATE SET record_json=excluded.record_json`, r.OperationID, raw); err != nil {
			return err
		}
	}
	return nil
}
func loadRemoteJournalSQL(db *sql.DB, s *persistedFederationState) error {
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='fed_compatibility'`).Scan(&n); err != nil {
		return err
	}
	if n == 0 {
		return nil
	}
	var raw []byte
	if err := db.QueryRow(`SELECT metadata_json FROM fed_compatibility WHERE id=1`).Scan(&raw); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	}
	if err := json.Unmarshal(raw, &s.Compatibility); err != nil {
		return err
	}
	rows, err := db.Query(`SELECT record_json FROM fed_operations ORDER BY operation_id`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := rows.Scan(&raw); err != nil {
			return err
		}
		var r RemoteOperationRecord
		if err := json.Unmarshal(raw, &r); err != nil {
			return err
		}
		s.Operations = append(s.Operations, r)
	}
	return rows.Err()
}
