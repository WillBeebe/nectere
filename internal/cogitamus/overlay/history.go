package overlay

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	historyFileName  = "overlay-history.jsonl"
	snapshotsDirName = "snapshots"
)

// ErrHistoryTampered indicates broken sequence numbers, prev_sha256 linkage,
// entry_sha256 mismatch, symlink attack, or snapshot digest mismatch.
var ErrHistoryTampered = errors.New("overlay: history hash chain tampered")

var historyMu sync.Mutex

type entryDigestPayload struct {
	ChangedIDs    []string `json:"changed_ids,omitempty"`
	Kind          string   `json:"kind"`
	Actor         string   `json:"actor,omitempty"`
	Reason        string   `json:"reason,omitempty"`
	SnapshotFile  string   `json:"snapshot_file,omitempty"`
	BundleSHA256  string   `json:"bundle_sha256"`
	PrevSHA256    string   `json:"prev_sha256"`
	Seq           uint64   `json:"seq"`
	RollbackToSeq uint64   `json:"rollback_to_seq,omitempty"`
	AppliedAtNs   int64    `json:"applied_at_ns"`
}

func computeEntrySHA256(e SnapshotEntry) (string, error) {
	body, err := json.Marshal(entryDigestPayload{
		ChangedIDs:    e.ChangedIDs,
		Kind:          e.Kind,
		Actor:         e.Actor,
		Reason:        e.Reason,
		SnapshotFile:  e.SnapshotFile,
		BundleSHA256:  e.BundleSHA256,
		PrevSHA256:    e.PrevSHA256,
		Seq:           e.Seq,
		RollbackToSeq: e.RollbackToSeq,
		AppliedAtNs:   e.AppliedAtNs,
	})
	if err != nil {
		return "", err
	}
	h := sha256.New()
	h.Write([]byte(HistoryEntryDomain))
	h.Write(body)
	return hex.EncodeToString(h.Sum(nil)), nil
}

func sha256Hex(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func historyLocations(overlayPath string) (resolved, historyPath, snapshotsDir string, err error) {
	p := strings.TrimSpace(overlayPath)
	if p == "" {
		p = DefaultPath()
	}
	if p == "" {
		return "", "", "", fmt.Errorf("%w: empty overlay path", ErrInvalidBundle)
	}
	dir := filepath.Dir(p)
	return p, filepath.Join(dir, historyFileName), filepath.Join(dir, snapshotsDirName), nil
}

func refuseSymlink(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: symlink at %s", ErrSymlinkRejected, filepath.Base(path))
	}
	return nil
}

func ensureSecureDir(dir string) error {
	if err := refuseSymlink(dir); err != nil {
		return err
	}
	info, err := os.Lstat(dir)
	if err == nil {
		if !info.IsDir() {
			return fmt.Errorf("%w: non-directory at %s", ErrInvalidBundle, filepath.Base(dir))
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return os.MkdirAll(dir, 0o700)
}

func writeFileAtomic(target string, data []byte) error {
	if err := refuseSymlink(target); err != nil {
		return err
	}
	dir := filepath.Dir(target)
	if err := ensureSecureDir(dir); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".overlay-tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := refuseSymlink(target); err != nil {
		return err
	}
	if err := os.Rename(tmpName, target); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func serializeHistoryJSONL(entries []SnapshotEntry) ([]byte, error) {
	var buf bytes.Buffer
	for _, e := range entries {
		line, err := json.Marshal(e)
		if err != nil {
			return nil, err
		}
		buf.Write(line)
		buf.WriteByte('\n')
	}
	return buf.Bytes(), nil
}

// VerifyHistory reads and cryptographically validates the entire hash-chained
// overlay ledger (`overlay-history.jsonl`) and every referenced snapshot file.
func VerifyHistory(overlayPath string) ([]SnapshotEntry, error) {
	historyMu.Lock()
	defer historyMu.Unlock()
	return verifyHistoryLocked(overlayPath)
}

func verifyHistoryLocked(overlayPath string) ([]SnapshotEntry, error) {
	resolved, historyPath, snapshotsDir, err := historyLocations(overlayPath)
	if err != nil {
		return nil, err
	}
	if err := refuseSymlink(resolved); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrHistoryTampered, err)
	}
	if err := refuseSymlink(historyPath); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrHistoryTampered, err)
	}
	if err := refuseSymlink(snapshotsDir); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrHistoryTampered, err)
	}

	info, err := os.Lstat(historyPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: history file is not a regular file", ErrHistoryTampered)
	}

	raw, err := os.ReadFile(historyPath)
	if err != nil {
		return nil, err
	}

	scanner := bufio.NewScanner(bytes.NewReader(raw))
	scanner.Buffer(make([]byte, 0, 64<<10), 4<<20)
	var entries []SnapshotEntry
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		var entry SnapshotEntry
		dec := json.NewDecoder(bytes.NewReader(line))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&entry); err != nil {
			return nil, fmt.Errorf("%w: corrupt history record JSON", ErrHistoryTampered)
		}
		var extra any
		if err := dec.Decode(&extra); err != io.EOF {
			return nil, fmt.Errorf("%w: trailing bytes in history record", ErrHistoryTampered)
		}
		expectedSeq := uint64(len(entries) + 1)
		if entry.Seq != expectedSeq {
			return nil, fmt.Errorf("%w: seq=%d want %d", ErrHistoryTampered, entry.Seq, expectedSeq)
		}
		if len(entries) == 0 {
			if entry.PrevSHA256 != "" {
				return nil, fmt.Errorf("%w: genesis entry has non-empty prev_sha256", ErrHistoryTampered)
			}
		} else if entry.PrevSHA256 != entries[len(entries)-1].EntrySHA256 {
			return nil, fmt.Errorf("%w: broken chain at seq=%d", ErrHistoryTampered, entry.Seq)
		}
		switch entry.Kind {
		case "seed", "apply", "rollback":
		default:
			return nil, fmt.Errorf("%w: invalid entry kind %q at seq=%d", ErrHistoryTampered, entry.Kind, entry.Seq)
		}
		expectedEntrySHA, err := computeEntrySHA256(entry)
		if err != nil || entry.EntrySHA256 != expectedEntrySHA {
			return nil, fmt.Errorf("%w: entry_sha256 mismatch at seq=%d", ErrHistoryTampered, entry.Seq)
		}
		if entry.Kind == "rollback" && entry.SnapshotFile == "" && entry.RollbackToSeq == 0 {
			if !isLowerHex64(entry.BundleSHA256) {
				return nil, fmt.Errorf("%w: invalid builtin rollback digest at seq=%d", ErrHistoryTampered, entry.Seq)
			}
			entries = append(entries, entry)
			continue
		}
		if !isSafeSnapshotFilename(entry.SnapshotFile) {
			return nil, fmt.Errorf("%w: unsafe snapshot filename at seq=%d", ErrHistoryTampered, entry.Seq)
		}
		snapPath := filepath.Join(snapshotsDir, entry.SnapshotFile)
		if err := refuseSymlink(snapPath); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrHistoryTampered, err)
		}
		snapInfo, err := os.Lstat(snapPath)
		if err != nil || !snapInfo.Mode().IsRegular() || snapInfo.Size() > MaxBundleBytes {
			return nil, fmt.Errorf("%w: missing or invalid snapshot at seq=%d", ErrHistoryTampered, entry.Seq)
		}
		snapRaw, err := os.ReadFile(snapPath)
		if err != nil {
			return nil, fmt.Errorf("%w: snapshot read failed at seq=%d", ErrHistoryTampered, entry.Seq)
		}
		if sha256Hex(snapRaw) != entry.BundleSHA256 {
			return nil, fmt.Errorf("%w: snapshot digest mismatch at seq=%d", ErrHistoryTampered, entry.Seq)
		}
		entries = append(entries, entry)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("%w: history scan failed", ErrHistoryTampered)
	}
	return entries, nil
}

func isSafeSnapshotFilename(name string) bool {
	if name == "" || name == "." || name == ".." {
		return false
	}
	if filepath.Base(name) != name {
		return false
	}
	return !strings.ContainsAny(name, `/\`)
}

func bundleChangedIDs(b Bundle) []string {
	var ids []string
	if b.StarterMemoria != nil {
		ids = append(ids, "starter_memoria")
	}
	if b.ReworkV2 != nil {
		ids = append(ids, "rework_v2")
	}
	if b.EvidenceCritic != nil {
		ids = append(ids, "evidence_critic")
	}
	return ids
}

// ApplyOverlay verifies b against opts, verifies any existing history chain,
// seeds an existing unrecorded regular bundle on disk if history is empty, writes
// an immutable snapshot + updated hash-chained ledger + active bundle atomically
// (`0600` files, `0700` dirs), and swaps Active().
func ApplyOverlay(overlayPath string, b Bundle, actor, reason string, opts ...VerifyOption) (SnapshotEntry, *Catalog, error) {
	historyMu.Lock()
	defer historyMu.Unlock()

	resolved, historyPath, snapshotsDir, err := historyLocations(overlayPath)
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	anchor, explicitNow := resolveTrustAnchor(opts...)
	if anchor.ForceBuiltin || IsForcedBuiltin() {
		return SnapshotEntry{}, nil, ErrForcedBuiltin
	}
	if err := refuseSymlink(resolved); err != nil {
		return SnapshotEntry{}, nil, err
	}
	if _, err := verifyParsedBundle(&b, anchor, false); err != nil {
		return SnapshotEntry{}, nil, err
	}
	canonicalRaw, err := b.CanonicalBytes()
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	reparsed, err := ParseAndVerify(canonicalRaw, opts...)
	if err != nil {
		return SnapshotEntry{}, nil, err
	}

	entries, err := verifyHistoryLocked(resolved)
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	if err := ensureSecureDir(filepath.Dir(resolved)); err != nil {
		return SnapshotEntry{}, nil, err
	}
	if err := ensureSecureDir(snapshotsDir); err != nil {
		return SnapshotEntry{}, nil, err
	}

	// Losslessly seed an unrecorded pre-existing bundle on disk before overwriting.
	if len(entries) == 0 {
		if info, statErr := os.Lstat(resolved); statErr == nil && info.Mode().IsRegular() && info.Size() > 0 && info.Size() <= MaxBundleBytes {
			if seedRaw, readErr := os.ReadFile(resolved); readErr == nil {
				seedEntry, writeErr := stageSnapshotEntry(entries, "seed", "system", "seed_preexisting", nil, 0, seedRaw, snapshotsDir)
				if writeErr != nil {
					return SnapshotEntry{}, nil, writeErr
				}
				entries = append(entries, seedEntry)
				ledgerBytes, serErr := serializeHistoryJSONL(entries)
				if serErr != nil {
					return SnapshotEntry{}, nil, serErr
				}
				if err := writeFileAtomic(historyPath, ledgerBytes); err != nil {
					return SnapshotEntry{}, nil, err
				}
			}
		}
	}

	applyEntry, err := stageSnapshotEntry(entries, "apply", actor, reason, bundleChangedIDs(*reparsed), 0, canonicalRaw, snapshotsDir)
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	nextEntries := append(entries, applyEntry)
	ledgerBytes, err := serializeHistoryJSONL(nextEntries)
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	if err := writeFileAtomic(historyPath, ledgerBytes); err != nil {
		return SnapshotEntry{}, nil, err
	}
	if err := writeFileAtomic(resolved, canonicalRaw); err != nil {
		return SnapshotEntry{}, nil, err
	}

	cat, err := catalogFromBundle(reparsed, anchor, len(nextEntries), explicitNow && clockFuncPtr.Load() == nil)
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	SetActive(cat)
	return applyEntry, cat, nil
}

// RollbackOverlay restores the active overlay on disk to targetSeq (or the
// immediately preceding snapshot when targetSeq == 0), appending an immutable
// "rollback" record to the hash chain and updating Active().
func RollbackOverlay(overlayPath string, targetSeq uint64, actor, reason string, opts ...VerifyOption) (SnapshotEntry, *Catalog, error) {
	historyMu.Lock()
	defer historyMu.Unlock()

	resolved, historyPath, snapshotsDir, err := historyLocations(overlayPath)
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	anchor, explicitNow := resolveTrustAnchor(opts...)
	if anchor.ForceBuiltin || IsForcedBuiltin() {
		return SnapshotEntry{}, nil, ErrForcedBuiltin
	}

	entries, err := verifyHistoryLocked(resolved)
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	if len(entries) == 0 {
		return SnapshotEntry{}, nil, fmt.Errorf("%w: no overlay history to roll back", ErrInvalidBundle)
	}

	var target SnapshotEntry
	var found bool
	if targetSeq == 0 {
		if len(entries) < 2 {
			return rollbackToBuiltin(resolved, historyPath, entries, actor, reason)
		}
		target = entries[len(entries)-2]
		found = true
	} else {
		for _, e := range entries {
			if e.Seq == targetSeq {
				target = e
				found = true
				break
			}
		}
	}
	if !found {
		return SnapshotEntry{}, nil, fmt.Errorf("%w: target sequence %d not found", ErrInvalidBundle, targetSeq)
	}
	if target.Kind == "rollback" && target.SnapshotFile == "" && target.RollbackToSeq == 0 {
		return rollbackToBuiltin(resolved, historyPath, entries, actor, reason)
	}

	snapPath := filepath.Join(snapshotsDir, target.SnapshotFile)
	snapRaw, err := os.ReadFile(snapPath)
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	if sha256Hex(snapRaw) != target.BundleSHA256 {
		return SnapshotEntry{}, nil, fmt.Errorf("%w: target snapshot digest mismatch", ErrHistoryTampered)
	}
	restored, err := ParseAndVerify(snapRaw, opts...)
	if err != nil {
		return SnapshotEntry{}, nil, err
	}

	rbEntry, err := stageSnapshotEntry(entries, "rollback", actor, reason, bundleChangedIDs(*restored), target.Seq, snapRaw, snapshotsDir)
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	nextEntries := append(entries, rbEntry)
	ledgerBytes, err := serializeHistoryJSONL(nextEntries)
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	if err := writeFileAtomic(historyPath, ledgerBytes); err != nil {
		return SnapshotEntry{}, nil, err
	}
	if err := writeFileAtomic(resolved, snapRaw); err != nil {
		return SnapshotEntry{}, nil, err
	}

	cat, err := catalogFromBundle(restored, anchor, len(nextEntries), explicitNow && clockFuncPtr.Load() == nil)
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	SetActive(cat)
	return rbEntry, cat, nil
}

func rollbackToBuiltin(resolved, historyPath string, prev []SnapshotEntry, actor, reason string) (SnapshotEntry, *Catalog, error) {
	base, err := BuiltinCatalog()
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	if err := refuseSymlink(resolved); err != nil {
		return SnapshotEntry{}, nil, err
	}
	if strings.TrimSpace(actor) == "" {
		actor = "operator"
	}
	if strings.TrimSpace(reason) == "" {
		reason = "rollback to builtin"
	}
	last := prev[len(prev)-1]
	entry := SnapshotEntry{
		Kind:          "rollback",
		Actor:         actor,
		Reason:        reason,
		BundleSHA256:  base.Status().BundleSHA256,
		PrevSHA256:    last.EntrySHA256,
		Seq:           last.Seq + 1,
		RollbackToSeq: 0,
		AppliedAtNs:   time.Now().UTC().UnixNano(),
	}
	entrySHA, err := computeEntrySHA256(entry)
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	entry.EntrySHA256 = entrySHA
	nextEntries := append(prev, entry)
	ledgerBytes, err := serializeHistoryJSONL(nextEntries)
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	if err := writeFileAtomic(historyPath, ledgerBytes); err != nil {
		return SnapshotEntry{}, nil, err
	}
	if err := os.Remove(resolved); err != nil && !errors.Is(err, os.ErrNotExist) {
		return SnapshotEntry{}, nil, err
	}
	base.status.HistoryEntries = len(nextEntries)
	SetActive(base)
	return entry, base, nil
}

func stageSnapshotEntry(
	prev []SnapshotEntry,
	kind, actor, reason string,
	changedIDs []string,
	rollbackToSeq uint64,
	raw []byte,
	snapshotsDir string,
) (SnapshotEntry, error) {
	seq := uint64(len(prev) + 1)
	prevSHA := ""
	if len(prev) > 0 {
		prevSHA = prev[len(prev)-1].EntrySHA256
	}
	bundleSHA := sha256Hex(raw)
	snapName := fmt.Sprintf("%06d-%s-%s.json", seq, kind, bundleSHA[:12])
	snapPath := filepath.Join(snapshotsDir, snapName)
	if err := writeFileAtomic(snapPath, raw); err != nil {
		return SnapshotEntry{}, err
	}
	entry := SnapshotEntry{
		ChangedIDs:    append([]string(nil), changedIDs...),
		Kind:          kind,
		Actor:         actor,
		Reason:        reason,
		SnapshotFile:  snapName,
		BundleSHA256:  bundleSHA,
		PrevSHA256:    prevSHA,
		Seq:           seq,
		RollbackToSeq: rollbackToSeq,
		AppliedAtNs:   time.Now().UnixNano(),
	}
	entrySHA, err := computeEntrySHA256(entry)
	if err != nil {
		return SnapshotEntry{}, err
	}
	entry.EntrySHA256 = entrySHA
	return entry, nil
}
