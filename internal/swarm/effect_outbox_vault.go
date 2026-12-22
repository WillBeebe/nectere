package swarm

import (
	"bufio"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nexum/v3/adapter"
)

// --- Encrypted 0600 Vault, Atomic Stream Writer & Receipt Store ---

func getOrNewVaultAEAD(key []byte) (cipher.AEAD, error) {
	if len(key) != 32 {
		return nil, adapter.ErrStorageKey
	}
	digest := sha256.Sum256(key)
	if cached, ok := vaultAEADCache.Load(digest); ok {
		return cached.(cipher.AEAD), nil
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	if vaultAEADCacheLen.Load() >= 512 {
		vaultAEADCache.Range(func(k, _ any) bool { vaultAEADCache.Delete(k); return true })
		vaultAEADCacheLen.Store(0)
	}
	actual, loaded := vaultAEADCache.LoadOrStore(digest, gcm)
	if !loaded {
		vaultAEADCacheLen.Add(1)
	}
	return actual.(cipher.AEAD), nil
}

func readSealedVaultJSON(gcm cipher.AEAD, key, aad []byte, path string, dest any) (bool, error) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if gcm == nil {
		if gcm, err = getOrNewVaultAEAD(key); err != nil {
			return true, err
		}
	}
	if len(raw) < gcm.NonceSize()+gcm.Overhead() {
		return true, adapter.ErrCorrupt
	}
	plain, err := gcm.Open(nil, raw[:gcm.NonceSize()], raw[gcm.NonceSize():], aad)
	if err != nil {
		return true, fmt.Errorf("%w: %v", adapter.ErrCorrupt, err)
	}
	defer clear(plain)
	if err := json.Unmarshal(plain, dest); err != nil {
		return true, fmt.Errorf("%w: %v", adapter.ErrCorrupt, err)
	}
	return true, nil
}

func writeSealedVaultJSON(gcm cipher.AEAD, key, aad []byte, path string, src any) error {
	var err error
	if gcm == nil {
		if gcm, err = getOrNewVaultAEAD(key); err != nil {
			return err
		}
	}
	plain, err := json.Marshal(src)
	if err != nil {
		return err
	}
	defer clear(plain)
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return err
	}
	blob := gcm.Seal(nonce, nonce, plain, aad)
	return atomicWriteStream0600(path, &effectTmpSeq, func(w io.Writer) error {
		bw := bufio.NewWriterSize(w, max(4096, len(blob)))
		if _, err := bw.Write(blob); err != nil {
			return err
		}
		return bw.Flush()
	})
}

func atomicWriteStream0600(path string, seq *atomic.Uint64, writeFn func(io.Writer) error) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp := fmt.Sprintf("%s.tmp.%d.%d", path, os.Getpid(), seq.Add(1))
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if err := writeFn(f); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	_ = os.Chmod(path, 0o600)
	return nil
}

func (eo *SwarmEffectOutbox) loadManifestLocked() error {
	var p effectManifestPayload
	exists, err := readSealedVaultJSON(eo.manifestAEAD, eo.vaultKey, eo.manifestAAD, eo.manifestPath, &p)
	if err != nil {
		return fmt.Errorf("load effect manifest: %w", err)
	}
	if !exists {
		return nil
	}
	if p.Version != effectManifestVersion {
		return fmt.Errorf("%w: manifest version %d", adapter.ErrVersion, p.Version)
	}
	if p.Effects == nil {
		p.Effects = make(map[string]ExternalEffectRecord)
	}
	eo.manifest = p
	return nil
}

func (eo *SwarmEffectOutbox) persistManifestLocked() error {
	eo.manifest.Version, eo.manifest.SwarmID = effectManifestVersion, eo.swarmID
	if eo.manifest.Effects == nil {
		eo.manifest.Effects = make(map[string]ExternalEffectRecord)
	}
	return writeSealedVaultJSON(eo.manifestAEAD, eo.vaultKey, eo.manifestAAD, eo.manifestPath, eo.manifest)
}

func (eo *SwarmEffectOutbox) orderedEffectIDs() []string {
	eo.mu.Lock()
	defer eo.mu.Unlock()
	if len(eo.manifest.Order) > 0 {
		return slices.Clone(eo.manifest.Order)
	}
	return slices.Sorted(maps.Keys(eo.manifest.Effects))
}

func (eo *SwarmEffectOutbox) mutateRecord(effectID string, persist bool, fn func(*ExternalEffectRecord)) (ExternalEffectRecord, error) {
	eo.mu.Lock()
	defer eo.mu.Unlock()
	rec := eo.manifest.Effects[effectID]
	fn(&rec)
	eo.manifest.Effects[effectID] = rec
	if persist {
		if err := eo.persistManifestLocked(); err != nil {
			return cloneExternalEffectRecord(rec), err
		}
	}
	return cloneExternalEffectRecord(rec), nil
}

func (eo *SwarmEffectOutbox) manifestRecord(effectID string) ExternalEffectRecord {
	if eo == nil {
		return ExternalEffectRecord{}
	}
	eo.mu.Lock()
	defer eo.mu.Unlock()
	return eo.manifest.Effects[effectID]
}

func (eo *SwarmEffectOutbox) syncFromAdapterLocked(effectID string, aRec adapter.EffectRecord, now time.Time, forceReceipt bool) ExternalEffectRecord {
	cur := eo.manifest.Effects[effectID]
	lifecycle.SyncEffectRecordWithReceipt(&cur, aRec, now, forceReceipt)
	eo.manifest.Effects[effectID] = cur
	return cur
}

type receiptVaultPayload[T any] struct {
	Version  int          `json:"version"`
	Receipts map[string]T `json:"receipts"`
}

type encryptedReceiptStore[T any] struct {
	mgr       *Manager
	mu        sync.Mutex
	filename  string
	aadPrefix string
}

func (s *encryptedReceiptStore[T]) loadLocked(swarmDir, swarmID string) (receiptVaultPayload[T], error) {
	st := receiptVaultPayload[T]{Version: effectReceiptVersion, Receipts: make(map[string]T)}
	_, err := readSealedVaultJSON(nil, s.mgr.vaultKey, []byte(s.aadPrefix+swarmID), filepath.Join(swarmDir, s.filename), &st)
	if st.Receipts == nil {
		st.Receipts = make(map[string]T)
	}
	return st, err
}

func (s *encryptedReceiptStore[T]) has(swarmDir, swarmID, digest string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, err := s.loadLocked(swarmDir, swarmID)
	if err != nil {
		return false, err
	}
	_, ok := st.Receipts[digest]
	return ok, nil
}

func (s *encryptedReceiptStore[T]) queryOutcome(ref adapter.EffectRef) (adapter.DestinationOutcome, error) {
	ls, err := s.mgr.getLiveShallow(ref.Tenant)
	if err != nil {
		return adapter.OutcomeUnknown, err
	}
	ok, err := s.has(ls.dir, ref.Tenant, ref.Digest)
	if err != nil {
		return adapter.OutcomeUnknown, err
	}
	if ok {
		return adapter.OutcomeConfirmed, nil
	}
	return adapter.OutcomeNotDispatched, nil
}

func (s *encryptedReceiptStore[T]) executeIdempotent(ref adapter.EffectRef, run func() (adapter.DestinationOutcome, T, error)) (adapter.DestinationOutcome, error) {
	ls, err := s.mgr.getLiveShallow(ref.Tenant)
	if err != nil {
		return adapter.OutcomeNotDispatched, err
	}
	if ok, err := s.has(ls.dir, ref.Tenant, ref.Digest); err != nil {
		return adapter.OutcomeUnknown, err
	} else if ok {
		return adapter.OutcomeConfirmed, nil
	}
	outcome, rec, err := run()
	if err != nil || outcome != adapter.OutcomeConfirmed {
		return outcome, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st, err := s.loadLocked(ls.dir, ref.Tenant)
	if err != nil {
		return adapter.OutcomeUnknown, err
	}
	st.Version, st.Receipts[ref.Digest] = effectReceiptVersion, rec
	if err := writeSealedVaultJSON(nil, s.mgr.vaultKey, []byte(s.aadPrefix+ref.Tenant), filepath.Join(ls.dir, s.filename), st); err != nil {
		return adapter.OutcomeUnknown, err
	}
	return adapter.OutcomeConfirmed, nil
}
