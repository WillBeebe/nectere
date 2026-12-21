package backend

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
)

var ErrJournalDurabilityUnknown = errors.New("operation journal publication may exist but durability could not be confirmed")

// OperationJournal is the sole writer of one data directory's operation log.
// The OS lock prevents competing processes/instances; per-record CAS fences
// stale asynchronous receipts. It does not execute or retry external effects.
type OperationJournal struct {
	*OperationJournalReader
	mu      sync.Mutex
	lock    *os.File
	closed  bool
	replace func(string, []byte) error
}

func OpenOperationJournal(dataDir string, key []byte, permit *JournalPermit) (*OperationJournal, error) {
	if permit == nil || !permit.checked {
		return nil, ErrJournalDisabled
	}
	if err := Preflight(dataDir, WriterCapabilities(), true); err != nil {
		return nil, err
	}
	reader, err := OpenOperationJournalReader(dataDir, key)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dataDir, 0700); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(dataDir, ".swarm-journal.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := lockOperationJournal(lock); err != nil {
		lock.Close()
		return nil, fmt.Errorf("operation journal already owned: %w", err)
	}
	opened := false
	defer func() {
		if !opened {
			_ = unlockOperationJournal(lock)
			_ = lock.Close()
		}
	}()
	if err := Preflight(dataDir, WriterCapabilities(), true); err != nil {
		return nil, err
	}
	// The compatibility floor is durable before any new-format journal artifact.
	if metadata, err := ReadCompatibility(dataDir); err != nil {
		return nil, err
	} else if metadata == nil {
		raw, err := json.Marshal(permit.metadata)
		if err != nil {
			return nil, err
		}
		if err := replaceOperationFile(filepath.Join(dataDir, CompatibilityFile), raw); err != nil {
			return nil, err
		}
	}
	if err := makeOperationDirectory(reader.dir); err != nil {
		return nil, err
	}
	opened = true
	return &OperationJournal{OperationJournalReader: reader, lock: lock, replace: replaceOperationFile}, nil
}

func (j *OperationJournal) Close() error {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return nil
	}
	j.closed = true
	return errors.Join(unlockOperationJournal(j.lock), j.lock.Close())
}

func (j *OperationJournal) Begin(record state.OperationRecord) (state.OperationRecord, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return state.OperationRecord{}, os.ErrClosed
	}
	if record.Revision != 1 || record.Phase != state.OperationIntended || len(record.CompletedStages) != 0 || len(record.LastVerifiedReceipt) != 0 {
		return state.OperationRecord{}, fmt.Errorf("%w: initial operation must be intended revision 1", state.ErrInvalidOperation)
	}
	if err := state.ValidateOperationRecord(record); err != nil {
		return state.OperationRecord{}, err
	}
	previous, err := j.Get(record.SwarmID, record.OperationID)
	if err == nil {
		if !sameOperationIdentity(previous, record) || !slicePrefix(record.StagingRefs, previous.StagingRefs) {
			return state.OperationRecord{}, state.ErrOperationConflict
		}
		return previous, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return state.OperationRecord{}, err
	}
	if err := j.write(record); err != nil {
		return state.OperationRecord{}, err
	}
	return state.CloneOperationRecord(record), nil
}

func (j *OperationJournal) Advance(next state.OperationRecord, expectedRevision uint64) (state.OperationRecord, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return state.OperationRecord{}, os.ErrClosed
	}
	if expectedRevision == ^uint64(0) || next.Revision != expectedRevision+1 {
		return state.OperationRecord{}, state.ErrOperationConflict
	}
	if err := state.ValidateOperationRecord(next); err != nil {
		return state.OperationRecord{}, err
	}
	previous, err := j.Get(next.SwarmID, next.OperationID)
	if err != nil {
		return state.OperationRecord{}, err
	}
	if previous.Revision != expectedRevision || !sameOperationIdentity(previous, next) || next.UpdatedAt.Before(previous.UpdatedAt) ||
		!validOperationPhaseChange(previous.Phase, next.Phase) || !slicePrefix(previous.CompletedStages, next.CompletedStages) ||
		!slicePrefix(previous.StagingRefs, next.StagingRefs) || (len(previous.LastVerifiedReceipt) != 0 && !slices.Equal(previous.LastVerifiedReceipt, next.LastVerifiedReceipt)) ||
		(previous.Phase == state.OperationConfirmed && (!slices.Equal(previous.LastVerifiedReceipt, next.LastVerifiedReceipt) || !slices.Equal(previous.CompletedStages, next.CompletedStages))) {
		return state.OperationRecord{}, state.ErrOperationConflict
	}
	if err := j.write(next); err != nil {
		return state.OperationRecord{}, err
	}
	return state.CloneOperationRecord(next), nil
}

func sameOperationIdentity(a, b state.OperationRecord) bool {
	return a.FormatVersion == b.FormatVersion && a.OperationID == b.OperationID && a.Kind == b.Kind && a.Actor == b.Actor &&
		a.FenceOwner == b.FenceOwner && a.RootSwarmID == b.RootSwarmID && a.SwarmID == b.SwarmID && a.TaskName == b.TaskName &&
		a.ChildSwarmID == b.ChildSwarmID && a.ExpectedGeneration == b.ExpectedGeneration && a.ExpectedProtocolHead == b.ExpectedProtocolHead &&
		a.ExpectedStatus == b.ExpectedStatus && a.PayloadHash == b.PayloadHash && a.GrantHash == b.GrantHash && a.EvidenceHash == b.EvidenceHash &&
		a.CreatedAt.Equal(b.CreatedAt) && reflect.DeepEqual(a.AllocationIDs, b.AllocationIDs)
}

func slicePrefix(prefix, values []string) bool {
	return len(prefix) <= len(values) && slices.Equal(prefix, values[:len(prefix)])
}
func validOperationPhaseChange(from, to string) bool {
	switch from {
	case state.OperationIntended:
		return to == state.OperationDispatching || to == state.OperationQuarantined
	case state.OperationDispatching:
		return to == state.OperationDispatching || to == state.OperationUnknown || to == state.OperationConfirmed || to == state.OperationQuarantined
	case state.OperationUnknown:
		return to == state.OperationUnknown || to == state.OperationConfirmed || to == state.OperationQuarantined
	case state.OperationConfirmed, state.OperationQuarantined:
		return from == to
	}
	return false
}

func (j *OperationJournal) write(record state.OperationRecord) error {
	raw, err := json.Marshal(record)
	if err != nil {
		return err
	}
	return j.seal(j.recordPath(record.SwarmID, record.OperationID), record.SwarmID, record.OperationID, raw)
}

func (j *OperationJournal) seal(path, swarmID, id string, raw []byte) error {
	nonce := make([]byte, j.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return err
	}
	envelope := operationEnvelope{FormatVersion: state.OperationFormatVersion, SwarmID: swarmID, OperationID: id,
		Nonce: nonce, Ciphertext: j.aead.Seal(nil, nonce, raw, operationAAD(swarmID, id))}
	encoded, err := json.Marshal(envelope)
	if err != nil {
		return err
	}
	if len(encoded) > maxOperationBytes {
		return fmt.Errorf("%w: record exceeds size limit", state.ErrInvalidOperation)
	}
	if err := makeOperationDirectory(filepath.Dir(path)); err != nil {
		return err
	}
	return j.replace(path, encoded)
}

// PutPayload stages detached immutable command inputs before Begin. The digest
// is a durable reference, never credentials or a serialized runtime pointer.
func (j *OperationJournal) PutPayload(swarmID string, payload []byte) (string, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return "", os.ErrClosed
	}
	if strings.TrimSpace(swarmID) == "" || len(payload) == 0 {
		return "", state.ErrInvalidOperation
	}
	hash := state.OperationDigest(payload)
	path := j.payloadPath(swarmID, hash)
	if previous, err := j.ReadPayload(swarmID, hash); err == nil {
		if !slices.Equal(previous, payload) {
			return "", state.ErrOperationConflict
		}
		return hash, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if err := j.seal(path, swarmID, "payload:"+hash, payload); err != nil {
		return "", err
	}
	return hash, nil
}

func (j *OperationJournal) payloadPath(swarmID, hash string) string {
	return filepath.Join(j.dir, ".payloads", state.OperationDigest([]byte(swarmID)), hash+".payload")
}

func (j *OperationJournal) ReadPayload(swarmID, hash string) ([]byte, error) {
	if len(hash) != 64 || strings.ContainsAny(hash, "/\\.") {
		return nil, state.ErrInvalidOperation
	}
	path := j.payloadPath(swarmID, hash)
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxOperationBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxOperationBytes {
		return nil, state.ErrInvalidOperation
	}
	var envelope operationEnvelope
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return nil, err
	}
	if envelope.FormatVersion != state.OperationFormatVersion || envelope.SwarmID != swarmID || envelope.OperationID != "payload:"+hash || len(envelope.Nonce) != j.aead.NonceSize() {
		return nil, state.ErrInvalidOperation
	}
	payload, err := j.aead.Open(nil, envelope.Nonce, envelope.Ciphertext, operationAAD(swarmID, "payload:"+hash))
	if err != nil {
		return nil, err
	}
	if state.OperationDigest(payload) != hash {
		return nil, state.ErrInvalidOperation
	}
	return payload, nil
}

func makeOperationDirectory(path string) error {
	if info, err := os.Stat(path); err == nil {
		if !info.IsDir() {
			return fmt.Errorf("operation path is not a directory: %s", path)
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	ancestor := filepath.Dir(path)
	for {
		if info, err := os.Stat(ancestor); err == nil {
			if !info.IsDir() {
				return fmt.Errorf("operation ancestor is not a directory: %s", ancestor)
			}
			break
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		parent := filepath.Dir(ancestor)
		if parent == ancestor {
			return fmt.Errorf("no existing operation ancestor: %s", path)
		}
		ancestor = parent
	}
	if err := os.MkdirAll(path, 0700); err != nil {
		return err
	}
	// Sync each potentially-created ancestor through the first existing parent.
	for dir := path; ; dir = filepath.Dir(dir) {
		if err := syncOperationDirectory(dir); err != nil {
			return err
		}
		if dir == ancestor {
			break
		}
	}
	return nil
}

func syncOperationDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func replaceOperationFile(path string, raw []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tmp-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(raw); err != nil {
		tmp.Close()
		return err
	}
	if err := errors.Join(tmp.Sync(), tmp.Close()); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return err
	}
	if err := syncOperationDirectory(filepath.Dir(path)); err != nil {
		return fmt.Errorf("%w: %v", ErrJournalDurabilityUnknown, err)
	}
	return nil
}
