package modeltaper

import (
	"bufio"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
)

const (
	overlayHistoryDomainV1 = "nectere.modeltaper.overlay.v1\x00"
	overlayHistoryGenesis  = "genesis"
	overlayHistoryFileName = "overlay-history.jsonl"
	overlaySnapshotsDir    = "snapshots"
	overlaySourcesDir      = "tapers"
)

// ErrHistoryTampered is returned when the overlay hash chain fails verification.
var ErrHistoryTampered = errors.New("modeltaper: overlay history hash chain tampered")

// SnapshotEntry is one record in the append-only, SHA-256 hash-chained overlay
// rollback ledger stored alongside the active runtime bundle.json.
type SnapshotEntry struct {
	ChangedIDs    []string `json:"changed_ids,omitempty"`
	PrevSHA256    string   `json:"prev_sha256"`
	BundleSHA256  string   `json:"bundle_sha256"`
	EntrySHA256   string   `json:"entry_sha256"`
	SnapshotFile  string   `json:"snapshot_file"`
	Actor         string   `json:"actor"`
	Reason        string   `json:"reason"`
	Kind          string   `json:"kind"` // "apply" | "rollback" | "seed"
	Seq           uint64   `json:"seq"`
	RollbackToSeq uint64   `json:"rollback_to_seq,omitempty"`
	AppliedAtNs   int64    `json:"applied_at_ns"`
}

func computeEntrySHA256(e SnapshotEntry) string {
	h := sha256.New()
	h.Write([]byte(overlayHistoryDomainV1))
	h.Write([]byte(e.PrevSHA256))
	h.Write([]byte{0})
	h.Write([]byte(e.BundleSHA256))
	h.Write([]byte{0})
	h.Write([]byte(e.Kind))
	h.Write([]byte{0})
	h.Write([]byte(e.Actor))
	h.Write([]byte{0})
	h.Write([]byte(e.Reason))
	h.Write([]byte{0})
	h.Write([]byte(e.SnapshotFile))
	h.Write([]byte{0})
	h.Write([]byte(strconv.FormatInt(e.AppliedAtNs, 10)))
	h.Write([]byte{0})
	h.Write([]byte(strconv.FormatUint(e.Seq, 10)))
	h.Write([]byte{0})
	h.Write([]byte(strconv.FormatUint(e.RollbackToSeq, 10)))
	h.Write([]byte{0})
	h.Write([]byte(strings.Join(e.ChangedIDs, ",")))
	return hex.EncodeToString(h.Sum(nil))
}

func historyPathFor(overlayPath string) string {
	return filepath.Join(filepath.Dir(overlayPath), overlayHistoryFileName)
}

func refuseSymlink(path string) error {
	fi, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refusing symlink path %q", path)
	}
	return nil
}

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	if err := refuseSymlink(path); err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".taper-tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// LoadOverlayBundle reads the raw overlay bundle at overlayPath without merging
// builtins. Returns (nil, false, nil) if the file does not exist.
func LoadOverlayBundle(overlayPath string) (*policy.Bundle, bool, error) {
	if overlayPath == "" || overlayPath == "builtin" {
		return nil, false, nil
	}
	if err := refuseSymlink(overlayPath); err != nil {
		return nil, false, err
	}
	data, err := os.ReadFile(overlayPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	var b policy.Bundle
	if err := json.Unmarshal(data, &b); err != nil {
		return nil, true, err
	}
	if _, err := b.Index(); err != nil {
		return nil, true, err
	}
	return &b, true, nil
}

// VerifyHistory reads and cryptographically verifies the entire overlay
// snapshot hash chain (including each referenced snapshot file's digest).
func VerifyHistory(overlayPath string) ([]SnapshotEntry, error) {
	hp := historyPathFor(overlayPath)
	if err := refuseSymlink(hp); err != nil {
		return nil, err
	}
	f, err := os.Open(hp)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()

	baseDir := filepath.Dir(overlayPath)
	var entries []SnapshotEntry
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	prev := overlayHistoryGenesis
	var wantSeq uint64 = 1
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var e SnapshotEntry
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			return nil, fmt.Errorf("%w: parse seq %d: %v", ErrHistoryTampered, wantSeq, err)
		}
		if e.Seq != wantSeq || e.PrevSHA256 != prev {
			return nil, fmt.Errorf("%w: chain break at seq %d", ErrHistoryTampered, e.Seq)
		}
		wantEntry := computeEntrySHA256(e)
		if subtle.ConstantTimeCompare([]byte(e.EntrySHA256), []byte(wantEntry)) != 1 {
			return nil, fmt.Errorf("%w: digest mismatch at seq %d", ErrHistoryTampered, e.Seq)
		}
		if e.SnapshotFile != "" {
			clean := filepath.Clean(e.SnapshotFile)
			if filepath.IsAbs(clean) || strings.HasPrefix(clean, "..") || !strings.HasPrefix(clean, overlaySnapshotsDir+string(filepath.Separator)) {
				return nil, fmt.Errorf("%w: invalid snapshot path at seq %d", ErrHistoryTampered, e.Seq)
			}
			snapBytes, rErr := os.ReadFile(filepath.Join(baseDir, clean))
			if rErr != nil {
				return nil, fmt.Errorf("%w: missing snapshot at seq %d: %v", ErrHistoryTampered, e.Seq, rErr)
			}
			if policy.Digest(string(snapBytes)) != e.BundleSHA256 {
				return nil, fmt.Errorf("%w: snapshot content mismatch at seq %d", ErrHistoryTampered, e.Seq)
			}
		}
		prev = e.EntrySHA256
		wantSeq++
		entries = append(entries, e)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return entries, nil
}

func appendHistoryEntry(overlayPath string, e SnapshotEntry) error {
	hp := historyPathFor(overlayPath)
	if err := refuseSymlink(hp); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(hp), 0o700); err != nil {
		return err
	}
	line, err := json.Marshal(e)
	if err != nil {
		return err
	}
	line = append(line, '\n')
	f, err := os.OpenFile(hp, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, wErr := f.Write(line)
	sErr := f.Sync()
	cErr := f.Close()
	return errors.Join(wErr, sErr, cErr)
}

// ExportFariDir writes the editable `.fari` source files and `catalog.json`
// for every taper profile in b into dir (refusing symlinks, mode 0600).
func ExportFariDir(dir string, b policy.Bundle) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	catalog := make(map[string][]string, len(b.Tapers))
	for id, t := range b.Tapers {
		if !policy.ValidID(id) {
			return fmt.Errorf("invalid taper id %q", id)
		}
		if err := writeFileAtomic(filepath.Join(dir, id+".fari"), []byte(t.Source), 0o600); err != nil {
			return err
		}
		aliases := make([]string, len(t.Aliases))
		copy(aliases, t.Aliases)
		sort.Strings(aliases)
		catalog[id] = aliases
	}
	catBytes, err := json.MarshalIndent(catalog, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic(filepath.Join(dir, "catalog.json"), append(catBytes, '\n'), 0o600)
}

// ApplyOverlay validates overlay against the embedded builtin catalog, records
// an immutable snapshot in the hash-chained history ledger (seeding any prior
// unrecorded overlay first so rollback is always lossless), writes overlayPath
// atomically, exports spoken `.fari` sources beside it, and returns the entry
// and newly merged live Catalog.
func ApplyOverlay(overlayPath string, overlay policy.Bundle, changedIDs []string, actor, reason string) (SnapshotEntry, *Catalog, error) {
	if overlayPath == "" || overlayPath == "builtin" {
		return SnapshotEntry{}, nil, errors.New("overlay path is required")
	}
	if _, err := overlay.Index(); err != nil {
		return SnapshotEntry{}, nil, err
	}
	base, err := BuiltinCatalog()
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	merged, err := base.WithOverlayBundle(overlay)
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	return commitOverlay(overlayPath, overlay, merged, changedIDs, "apply", 0, actor, reason)
}

// RollbackOverlay restores the active runtime overlay to targetSeq (or the
// immediately preceding entry when targetSeq == 0), appending a new hash-chained
// rollback record so history remains strictly append-only.
func RollbackOverlay(overlayPath string, targetSeq uint64, actor, reason string) (SnapshotEntry, *Catalog, error) {
	if overlayPath == "" || overlayPath == "builtin" {
		return SnapshotEntry{}, nil, errors.New("overlay path is required")
	}
	entries, err := VerifyHistory(overlayPath)
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	if len(entries) == 0 {
		return SnapshotEntry{}, nil, errors.New("no overlay history snapshots available")
	}
	if targetSeq == 0 {
		if len(entries) < 2 {
			// Roll back to builtin by removing overlayPath and appending a rollback marker.
			return rollbackToBuiltin(overlayPath, entries[len(entries)-1], actor, reason)
		}
		targetSeq = entries[len(entries)-2].Seq
	}
	var target *SnapshotEntry
	for i := range entries {
		if entries[i].Seq == targetSeq {
			target = &entries[i]
			break
		}
	}
	if target == nil {
		return SnapshotEntry{}, nil, fmt.Errorf("overlay snapshot seq %d not found", targetSeq)
	}
	if target.SnapshotFile == "" {
		return rollbackToBuiltin(overlayPath, entries[len(entries)-1], actor, reason)
	}
	snapPath := filepath.Join(filepath.Dir(overlayPath), filepath.Clean(target.SnapshotFile))
	raw, err := os.ReadFile(snapPath)
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	var b policy.Bundle
	if err := json.Unmarshal(raw, &b); err != nil {
		return SnapshotEntry{}, nil, err
	}
	base, err := BuiltinCatalog()
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	merged, err := base.WithOverlayBundle(b)
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	if strings.TrimSpace(reason) == "" {
		reason = fmt.Sprintf("rollback to seq %d", targetSeq)
	}
	return commitOverlay(overlayPath, b, merged, nil, "rollback", targetSeq, actor, reason)
}

func rollbackToBuiltin(overlayPath string, latest SnapshotEntry, actor, reason string) (SnapshotEntry, *Catalog, error) {
	base, err := BuiltinCatalog()
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	if err := refuseSymlink(overlayPath); err != nil {
		return SnapshotEntry{}, nil, err
	}
	if err := os.Remove(overlayPath); err != nil && !os.IsNotExist(err) {
		return SnapshotEntry{}, nil, err
	}
	if strings.TrimSpace(actor) == "" {
		actor = "operator"
	}
	if strings.TrimSpace(reason) == "" {
		reason = "rollback to builtin"
	}
	entry := SnapshotEntry{
		PrevSHA256:    latest.EntrySHA256,
		BundleSHA256:  policy.Digest(string(builtins)),
		Actor:         actor,
		Reason:        reason,
		Kind:          "rollback",
		Seq:           latest.Seq + 1,
		RollbackToSeq: 0,
		AppliedAtNs:   time.Now().UTC().UnixNano(),
	}
	entry.EntrySHA256 = computeEntrySHA256(entry)
	if err := appendHistoryEntry(overlayPath, entry); err != nil {
		return SnapshotEntry{}, nil, err
	}
	return entry, base, nil
}

func commitOverlay(overlayPath string, overlay policy.Bundle, merged *Catalog, changedIDs []string, kind string, rollbackTo uint64, actor, reason string) (SnapshotEntry, *Catalog, error) {
	entries, err := VerifyHistory(overlayPath)
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	baseDir := filepath.Dir(overlayPath)
	if err := os.MkdirAll(filepath.Join(baseDir, overlaySnapshotsDir), 0o700); err != nil {
		return SnapshotEntry{}, nil, err
	}
	prevHash := overlayHistoryGenesis
	var nextSeq uint64 = 1
	if len(entries) > 0 {
		last := entries[len(entries)-1]
		prevHash = last.EntrySHA256
		nextSeq = last.Seq + 1
	} else if prevBytes, rErr := os.ReadFile(overlayPath); rErr == nil && len(prevBytes) > 0 {
		// Seed any pre-existing overlay before overwriting so rollback stays lossless.
		prevSHA := policy.Digest(string(prevBytes))
		seedFile := filepath.Join(overlaySnapshotsDir, fmt.Sprintf("%06d-%s.bundle.json", nextSeq, prevSHA[:12]))
		if wErr := writeFileAtomic(filepath.Join(baseDir, seedFile), prevBytes, 0o600); wErr != nil {
			return SnapshotEntry{}, nil, wErr
		}
		seed := SnapshotEntry{
			PrevSHA256:   prevHash,
			BundleSHA256: prevSHA,
			SnapshotFile: seedFile,
			Actor:        "system",
			Reason:       "seed pre-existing overlay before first managed update",
			Kind:         "seed",
			Seq:          nextSeq,
			AppliedAtNs:  time.Now().UTC().UnixNano(),
		}
		seed.EntrySHA256 = computeEntrySHA256(seed)
		if aErr := appendHistoryEntry(overlayPath, seed); aErr != nil {
			return SnapshotEntry{}, nil, aErr
		}
		prevHash = seed.EntrySHA256
		nextSeq++
	}

	encoded, err := json.MarshalIndent(overlay, "", "  ")
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	encoded = append(encoded, '\n')
	bundleSHA := policy.Digest(string(encoded))
	snapFile := filepath.Join(overlaySnapshotsDir, fmt.Sprintf("%06d-%s.bundle.json", nextSeq, bundleSHA[:12]))
	if err := writeFileAtomic(filepath.Join(baseDir, snapFile), encoded, 0o600); err != nil {
		return SnapshotEntry{}, nil, err
	}
	if err := writeFileAtomic(overlayPath, encoded, 0o600); err != nil {
		return SnapshotEntry{}, nil, err
	}
	if err := ExportFariDir(filepath.Join(baseDir, overlaySourcesDir), overlay); err != nil {
		return SnapshotEntry{}, nil, err
	}
	if strings.TrimSpace(actor) == "" {
		actor = "optimizer"
	}
	if strings.TrimSpace(reason) == "" {
		reason = kind
	}
	sortedIDs := append([]string(nil), changedIDs...)
	sort.Strings(sortedIDs)
	entry := SnapshotEntry{
		ChangedIDs:    sortedIDs,
		PrevSHA256:    prevHash,
		BundleSHA256:  bundleSHA,
		SnapshotFile:  snapFile,
		Actor:         actor,
		Reason:        reason,
		Kind:          kind,
		Seq:           nextSeq,
		RollbackToSeq: rollbackTo,
		AppliedAtNs:   time.Now().UTC().UnixNano(),
	}
	entry.EntrySHA256 = computeEntrySHA256(entry)
	if err := appendHistoryEntry(overlayPath, entry); err != nil {
		return SnapshotEntry{}, nil, err
	}
	return entry, merged, nil
}
