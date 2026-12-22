package backend

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
)

const (
	OperationJournalDirectory = "swarm-operations"
	maxOperationBytes         = 16 << 20
)

// OperationJournalReader only inspects encrypted records. Opening/reading a
// missing journal does not create directories, metadata, or a vault key.
// This file-backed journal is distinct from SQLite/Postgres projections: no
// cross-store transaction is implied, including when commitments use Postgres.
type OperationJournalReader struct {
	dir  string
	aead cipher.AEAD
}

type operationEnvelope struct {
	FormatVersion int    `json:"format_version"`
	SwarmID       string `json:"swarm_id"`
	OperationID   string `json:"operation_id"`
	Nonce         []byte `json:"nonce"`
	Ciphertext    []byte `json:"ciphertext"`
}

func OpenOperationJournalReader(dataDir string, key []byte) (*OperationJournalReader, error) {
	if err := Preflight(dataDir, state.ReaderCapabilities(), false); err != nil {
		return nil, err
	}
	dir := filepath.Join(dataDir, OperationJournalDirectory)
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("operation journal key: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &OperationJournalReader{dir: dir, aead: aead}, nil
}

func operationAAD(swarmID, operationID string) []byte {
	return []byte(fmt.Sprintf("nectere/swarm-operation/v1:%d:%s:%s", len(swarmID), swarmID, operationID))
}

func (r *OperationJournalReader) recordPath(swarmID, operationID string) string {
	return filepath.Join(r.dir, state.OperationDigest([]byte(swarmID)), state.OperationDigest([]byte(operationID))+".op")
}

func (r *OperationJournalReader) Get(swarmID, operationID string) (state.OperationRecord, error) {
	if strings.TrimSpace(swarmID) == "" || strings.TrimSpace(operationID) == "" {
		return state.OperationRecord{}, fmt.Errorf("%w: missing operation identity", state.ErrInvalidOperation)
	}
	return r.read(r.recordPath(swarmID, operationID), swarmID, operationID)
}

// List returns detached records in a stable order. Corrupt/unrecognized records
// are errors, never silently omitted from admission or downgrade decisions.
func (r *OperationJournalReader) List(swarmID string) ([]state.OperationRecord, error) {
	if strings.TrimSpace(swarmID) == "" {
		return nil, fmt.Errorf("%w: missing swarm scope", state.ErrInvalidOperation)
	}
	entries, err := os.ReadDir(filepath.Join(r.dir, state.OperationDigest([]byte(swarmID))))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var records []state.OperationRecord
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".tmp-") {
			continue // Unpublished staging files are never durable operation identity.
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".op") {
			return nil, fmt.Errorf("%w: unrecognized operation entry %q", state.ErrInvalidOperation, entry.Name())
		}
		path := filepath.Join(r.dir, state.OperationDigest([]byte(swarmID)), entry.Name())
		record, err := r.read(path, swarmID, "")
		if err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	sort.Slice(records, func(i, j int) bool { return records[i].OperationID < records[j].OperationID })
	return records, nil
}

// ListAll authenticates every durable operation, including scopes omitted by a
// failed snapshot load. Startup must not silently forget such pending fences.
func (r *OperationJournalReader) ListAll() ([]state.OperationRecord, error) {
	scopes, err := os.ReadDir(r.dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var records []state.OperationRecord
	for _, scope := range scopes {
		if scope.Name() == ".payloads" && scope.IsDir() {
			continue
		}
		if strings.HasPrefix(scope.Name(), ".tmp-") {
			continue
		}
		if !scope.IsDir() || len(scope.Name()) != 64 {
			return nil, fmt.Errorf("%w: unrecognized journal scope %q", state.ErrInvalidOperation, scope.Name())
		}
		entries, err := os.ReadDir(filepath.Join(r.dir, scope.Name()))
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), ".tmp-") {
				continue
			}
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".op") {
				return nil, fmt.Errorf("%w: unrecognized operation entry %q", state.ErrInvalidOperation, entry.Name())
			}
			path := filepath.Join(r.dir, scope.Name(), entry.Name())
			f, err := os.Open(path)
			if err != nil {
				return nil, err
			}
			raw, readErr := io.ReadAll(io.LimitReader(f, maxOperationBytes+1))
			closeErr := f.Close()
			if err := errors.Join(readErr, closeErr); err != nil {
				return nil, err
			}
			if len(raw) > maxOperationBytes {
				return nil, state.ErrInvalidOperation
			}
			var header operationEnvelope
			if err := json.Unmarshal(raw, &header); err != nil {
				return nil, fmt.Errorf("%w: decode operation scope: %v", state.ErrInvalidOperation, err)
			}
			record, err := r.read(path, header.SwarmID, header.OperationID)
			if err != nil {
				return nil, err
			}
			records = append(records, record)
		}
	}
	sort.Slice(records, func(i, j int) bool {
		if records[i].SwarmID != records[j].SwarmID {
			return records[i].SwarmID < records[j].SwarmID
		}
		return records[i].OperationID < records[j].OperationID
	})
	return records, nil
}

func (r *OperationJournalReader) SwarmIDs() ([]string, error) {
	records, err := r.ListAll()
	if err != nil {
		return nil, err
	}
	var ids []string
	for _, record := range records {
		if len(ids) == 0 || ids[len(ids)-1] != record.SwarmID {
			ids = append(ids, record.SwarmID)
		}
	}
	return ids, nil
}

func (r *OperationJournalReader) read(path, swarmID, operationID string) (state.OperationRecord, error) {
	var record state.OperationRecord
	f, err := os.Open(path)
	if err != nil {
		return record, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxOperationBytes+1))
	if err != nil {
		return record, err
	}
	if len(raw) > maxOperationBytes {
		return record, fmt.Errorf("%w: record exceeds size limit", state.ErrInvalidOperation)
	}
	var envelope operationEnvelope
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return record, fmt.Errorf("%w: decode envelope: %v", state.ErrInvalidOperation, err)
	}
	if envelope.FormatVersion != state.OperationFormatVersion || envelope.SwarmID != swarmID ||
		(operationID != "" && envelope.OperationID != operationID) || path != r.recordPath(envelope.SwarmID, envelope.OperationID) ||
		len(envelope.Nonce) != r.aead.NonceSize() {
		return record, fmt.Errorf("%w: operation envelope identity/version mismatch", state.ErrInvalidOperation)
	}
	cleartext, err := r.aead.Open(nil, envelope.Nonce, envelope.Ciphertext, operationAAD(envelope.SwarmID, envelope.OperationID))
	if err != nil {
		return record, fmt.Errorf("%w: operation envelope authentication failed", state.ErrInvalidOperation)
	}
	record, err = state.DecodeOperationRecord(cleartext)
	if err != nil {
		return record, err
	}
	if record.SwarmID != envelope.SwarmID || record.OperationID != envelope.OperationID {
		return state.OperationRecord{}, fmt.Errorf("%w: encrypted record identity mismatch", state.ErrInvalidOperation)
	}
	return record, nil
}
