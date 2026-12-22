package modelguide

import (
	"bufio"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/modelguide/policy"
)

const (
	guideHistoryDomainV1 = "nectere.modelguide.overlay.v1\x00"
	guideHistoryGenesis  = "genesis"
	guideHistoryFileName = "overlay-history.jsonl"
	guideSnapshotsDir    = "snapshots"
	guideSourcesDir      = "guides"
)

// ErrHistoryTampered is returned when the model guide overlay hash chain is invalid.
var ErrHistoryTampered = errors.New("modelguide: overlay history hash chain tampered")

// SnapshotEntry records one hash-chained model guide overlay apply or rollback.
type SnapshotEntry struct {
	ChangedIDs    []string `json:"changed_ids,omitempty"`
	PrevSHA256    string   `json:"prev_sha256"`
	BundleSHA256  string   `json:"bundle_sha256"`
	EntrySHA256   string   `json:"entry_sha256"`
	SnapshotFile  string   `json:"snapshot_file"`
	Actor         string   `json:"actor"`
	Reason        string   `json:"reason"`
	Kind          string   `json:"kind"`
	Seq           uint64   `json:"seq"`
	RollbackToSeq uint64   `json:"rollback_to_seq,omitempty"`
	AppliedAtNs   int64    `json:"applied_at_ns"`
}

func computeGuideEntrySHA256(e SnapshotEntry) string {
	h := sha256.New()
	h.Write([]byte(guideHistoryDomainV1))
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

// BuildScoreOverlay converts bounded replay score suggestions (from Replay)
// into a validated overlay bundle without invoking faric at runtime. It never
// modifies "default" and never relaxes a denial into a grant.
func (c *Catalog) BuildScoreOverlay(existing *policy.Bundle, rows []Replay) (policy.Bundle, []string, error) {
	overlay := policy.Bundle{Schema: policy.Schema, Guides: map[string]policy.Guide{}}
	if existing != nil {
		for id, g := range existing.Guides {
			overlay.Guides[id] = policy.Guide{
				Aliases: slices.Clone(g.Aliases),
				Digest:  g.Digest,
				Source:  g.Source,
				Rules:   maps.Clone(g.Rules),
			}
		}
	}
	for _, r := range rows {
		if r.SuggestedScore == nil {
			continue
		}
		if r.Guide == "default" {
			return policy.Bundle{}, nil, fmt.Errorf("build score overlay: cannot modify shared guide %q", r.Guide)
		}
		if _, ok := c.bundle.Guides[r.Guide]; !ok {
			return policy.Bundle{}, nil, fmt.Errorf("build score overlay: unknown guide %q", r.Guide)
		}
	}
	var changed []string
	for _, id := range c.IDs() {
		if id == "default" {
			continue
		}
		src, err := c.Proposal(id, rows)
		if err != nil {
			return policy.Bundle{}, nil, fmt.Errorf("build score overlay for %s: %w", id, err)
		}
		if src == "" {
			continue
		}
		base := c.bundle.Guides[id]
		exact := make(map[string]policy.Rule, len(policy.Cases()))
		for _, w := range policy.Cases() {
			exact[w.Key()] = base.Rule(w)
		}
		for _, r := range rows {
			if r.Guide != id || r.Revision != base.Digest || r.SuggestedScore == nil {
				continue
			}
			cur := exact[r.Work.Key()]
			if cur.Deny != "" || cur.Brief == "" {
				continue
			}
			score := *r.SuggestedScore
			if score < 0 {
				score = 0
			} else if score > 100 {
				score = 100
			}
			// Enforce max +/-5 point step per cycle.
			if score-cur.Score > 5 {
				score = cur.Score + 5
			} else if cur.Score-score > 5 {
				score = cur.Score - 5
			}
			cur.Score = score
			exact[r.Work.Key()] = cur
		}
		compact := CompactRules(exact)
		src, err = RenderFari(extractHeaderComment(base.Source), compact)
		if err != nil {
			return policy.Bundle{}, nil, fmt.Errorf("render score overlay for %s: %w", id, err)
		}
		aliases := slices.Clone(base.Aliases)
		sort.Strings(aliases)
		overlay.Guides[id] = policy.Guide{
			Aliases: aliases,
			Digest:  policy.Digest(src),
			Source:  src,
			Rules:   compact,
		}
		changed = append(changed, id)
	}
	sort.Strings(changed)
	if len(changed) == 0 {
		return overlay, nil, nil
	}
	if _, err := overlay.Index(); err != nil {
		return policy.Bundle{}, nil, err
	}
	return overlay, changed, nil
}

// LoadOverlayBundle reads the raw overlay bundle without merging builtins.
func LoadOverlayBundle(overlayPath string) (*policy.Bundle, bool, error) {
	if overlayPath == "" || overlayPath == "builtin" {
		return nil, false, nil
	}
	if err := refuseGuideSymlink(overlayPath); err != nil {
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

// VerifyHistory validates the append-only SHA-256 hash chain for overlayPath.
func VerifyHistory(overlayPath string) ([]SnapshotEntry, error) {
	hp := filepath.Join(filepath.Dir(overlayPath), guideHistoryFileName)
	if err := refuseGuideSymlink(hp); err != nil {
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
	prev := guideHistoryGenesis
	var wantSeq uint64 = 1
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var e SnapshotEntry
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrHistoryTampered, err)
		}
		if e.Seq != wantSeq || e.PrevSHA256 != prev {
			return nil, fmt.Errorf("%w: chain break at seq %d", ErrHistoryTampered, e.Seq)
		}
		if subtle.ConstantTimeCompare([]byte(e.EntrySHA256), []byte(computeGuideEntrySHA256(e))) != 1 {
			return nil, fmt.Errorf("%w: digest mismatch at seq %d", ErrHistoryTampered, e.Seq)
		}
		if e.SnapshotFile != "" {
			clean := filepath.Clean(e.SnapshotFile)
			if filepath.IsAbs(clean) || strings.HasPrefix(clean, "..") || !strings.HasPrefix(clean, guideSnapshotsDir+string(filepath.Separator)) {
				return nil, fmt.Errorf("%w: invalid snapshot path at seq %d", ErrHistoryTampered, e.Seq)
			}
			raw, rErr := os.ReadFile(filepath.Join(baseDir, clean))
			if rErr != nil || policy.Digest(string(raw)) != e.BundleSHA256 {
				return nil, fmt.Errorf("%w: snapshot mismatch at seq %d", ErrHistoryTampered, e.Seq)
			}
		}
		prev = e.EntrySHA256
		wantSeq++
		entries = append(entries, e)
	}
	return entries, sc.Err()
}

// ExportFariDir writes `.fari` sources and `catalog.json` for b into dir.
func ExportFariDir(dir string, b policy.Bundle) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	catalog := make(map[string][]string, len(b.Guides))
	for id, g := range b.Guides {
		if !policy.ValidID(id) {
			return fmt.Errorf("invalid guide id %q", id)
		}
		if err := writeGuideAtomic(filepath.Join(dir, id+".fari"), []byte(g.Source), 0o600); err != nil {
			return err
		}
		aliases := make([]string, len(g.Aliases))
		copy(aliases, g.Aliases)
		sort.Strings(aliases)
		catalog[id] = aliases
	}
	raw, err := json.MarshalIndent(catalog, "", "  ")
	if err != nil {
		return err
	}
	return writeGuideAtomic(filepath.Join(dir, "catalog.json"), append(raw, '\n'), 0o600)
}

// ApplyOverlay validates and atomically writes overlay with a hash-chained snapshot.
func ApplyOverlay(overlayPath string, overlay policy.Bundle, changedIDs []string, actor, reason string) (SnapshotEntry, *Catalog, error) {
	if overlayPath == "" || overlayPath == "builtin" {
		return SnapshotEntry{}, nil, errors.New("overlay path is required")
	}
	encoded, err := json.MarshalIndent(overlay, "", "  ")
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	encoded = append(encoded, '\n')
	base, err := BuiltinCatalog()
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	merged, err := base.WithOverlay(encoded)
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	return commitGuideOverlay(overlayPath, overlay, encoded, merged, changedIDs, "apply", 0, actor, reason)
}

// RollbackOverlay restores targetSeq (or the previous snapshot when targetSeq == 0).
func RollbackOverlay(overlayPath string, targetSeq uint64, actor, reason string) (SnapshotEntry, *Catalog, error) {
	entries, err := VerifyHistory(overlayPath)
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	if len(entries) == 0 {
		return SnapshotEntry{}, nil, errors.New("no guide overlay history available")
	}
	if targetSeq == 0 {
		if len(entries) < 2 {
			return rollbackGuideToBuiltin(overlayPath, entries[len(entries)-1], actor, reason)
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
		return SnapshotEntry{}, nil, fmt.Errorf("guide snapshot seq %d not found", targetSeq)
	}
	if target.SnapshotFile == "" {
		return rollbackGuideToBuiltin(overlayPath, entries[len(entries)-1], actor, reason)
	}
	raw, err := os.ReadFile(filepath.Join(filepath.Dir(overlayPath), filepath.Clean(target.SnapshotFile)))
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
	merged, err := base.WithOverlay(raw)
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	if strings.TrimSpace(reason) == "" {
		reason = fmt.Sprintf("rollback to seq %d", targetSeq)
	}
	return commitGuideOverlay(overlayPath, b, raw, merged, nil, "rollback", targetSeq, actor, reason)
}

func rollbackGuideToBuiltin(overlayPath string, latest SnapshotEntry, actor, reason string) (SnapshotEntry, *Catalog, error) {
	base, err := BuiltinCatalog()
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	if err := refuseGuideSymlink(overlayPath); err != nil {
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
	e := SnapshotEntry{
		PrevSHA256:   latest.EntrySHA256,
		BundleSHA256: policy.Digest(string(builtins)),
		Actor:        actor,
		Reason:       reason,
		Kind:         "rollback",
		Seq:          latest.Seq + 1,
		AppliedAtNs:  time.Now().UTC().UnixNano(),
	}
	e.EntrySHA256 = computeGuideEntrySHA256(e)
	if err := appendGuideHistory(overlayPath, e); err != nil {
		return SnapshotEntry{}, nil, err
	}
	return e, base, nil
}

func commitGuideOverlay(overlayPath string, overlay policy.Bundle, encoded []byte, merged *Catalog, changedIDs []string, kind string, rollbackTo uint64, actor, reason string) (SnapshotEntry, *Catalog, error) {
	entries, err := VerifyHistory(overlayPath)
	if err != nil {
		return SnapshotEntry{}, nil, err
	}
	baseDir := filepath.Dir(overlayPath)
	if err := os.MkdirAll(filepath.Join(baseDir, guideSnapshotsDir), 0o700); err != nil {
		return SnapshotEntry{}, nil, err
	}
	prevHash := guideHistoryGenesis
	var nextSeq uint64 = 1
	if len(entries) > 0 {
		last := entries[len(entries)-1]
		prevHash = last.EntrySHA256
		nextSeq = last.Seq + 1
	} else if prevBytes, rErr := os.ReadFile(overlayPath); rErr == nil && len(prevBytes) > 0 {
		prevSHA := policy.Digest(string(prevBytes))
		seedFile := filepath.Join(guideSnapshotsDir, fmt.Sprintf("%06d-%s.bundle.json", nextSeq, prevSHA[:12]))
		if wErr := writeGuideAtomic(filepath.Join(baseDir, seedFile), prevBytes, 0o600); wErr != nil {
			return SnapshotEntry{}, nil, wErr
		}
		seed := SnapshotEntry{
			PrevSHA256:   prevHash,
			BundleSHA256: prevSHA,
			SnapshotFile: seedFile,
			Actor:        "system",
			Reason:       "seed pre-existing guide overlay before first managed update",
			Kind:         "seed",
			Seq:          nextSeq,
			AppliedAtNs:  time.Now().UTC().UnixNano(),
		}
		seed.EntrySHA256 = computeGuideEntrySHA256(seed)
		if aErr := appendGuideHistory(overlayPath, seed); aErr != nil {
			return SnapshotEntry{}, nil, aErr
		}
		prevHash = seed.EntrySHA256
		nextSeq++
	}
	bundleSHA := policy.Digest(string(encoded))
	snapFile := filepath.Join(guideSnapshotsDir, fmt.Sprintf("%06d-%s.bundle.json", nextSeq, bundleSHA[:12]))
	if err := writeGuideAtomic(filepath.Join(baseDir, snapFile), encoded, 0o600); err != nil {
		return SnapshotEntry{}, nil, err
	}
	if err := writeGuideAtomic(overlayPath, encoded, 0o600); err != nil {
		return SnapshotEntry{}, nil, err
	}
	if err := ExportFariDir(filepath.Join(baseDir, guideSourcesDir), overlay); err != nil {
		return SnapshotEntry{}, nil, err
	}
	if strings.TrimSpace(actor) == "" {
		actor = "optimizer"
	}
	if strings.TrimSpace(reason) == "" {
		reason = kind
	}
	sorted := slices.Clone(changedIDs)
	sort.Strings(sorted)
	e := SnapshotEntry{
		ChangedIDs:    sorted,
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
	e.EntrySHA256 = computeGuideEntrySHA256(e)
	if err := appendGuideHistory(overlayPath, e); err != nil {
		return SnapshotEntry{}, nil, err
	}
	return e, merged, nil
}

func appendGuideHistory(overlayPath string, e SnapshotEntry) error {
	hp := filepath.Join(filepath.Dir(overlayPath), guideHistoryFileName)
	if err := refuseGuideSymlink(hp); err != nil {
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

func refuseGuideSymlink(path string) error {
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

func writeGuideAtomic(path string, data []byte, perm os.FileMode) error {
	if err := refuseGuideSymlink(path); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".guide-tmp-*")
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
