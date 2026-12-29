// Package memrouting provides strictly advisory Memoria-backed domain routing,
// shift detection, risk-directed curiosity probes, modeltaper advisory hints,
// and multi-host Comlink partner recall. It never grants permissions, mutates
// Nexum leases, overrides strict_model_pin or node_selector, or weakens
// cross-family witness separation.
package memrouting

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/bits"
	"os"
	"regexp"
	"slices"
	"strings"

	"github.com/WillBeebe/memoria/pinned"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
)

const (
	// SnapshotSchema identifies canonical content-addressed memrouting count snapshots.
	SnapshotSchema = "nectere-memrouting-counts-v1"
	// MaxSnapshotBytes bounds snapshot reads to prevent oversized payloads.
	MaxSnapshotBytes = 65536
	// MaxSnapshotRecords caps (domain, model) entries in one snapshot.
	MaxSnapshotRecords = 256
	// MaxSnapshotPartners caps (domain, peer) partner entries in one snapshot.
	MaxSnapshotPartners = 256

	maxOutcomeCount = 1_000_000_000
	maxEvidenceM    = 4_000_000_000
)

var (
	roomNameRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)
	digestRe   = regexp.MustCompile(`^[0-9a-f]{64}$`)
	tokenRe    = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,127}$`)
)

// DomainModelRecord stores bounded, transcript-free outcomes for one (domain, model) pair.
type DomainModelRecord struct {
	Domain    string `json:"domain"`
	Model     string `json:"model"`
	Hits      int64  `json:"hits"`
	Total     int64  `json:"total"`
	Tail16    uint16 `json:"tail16"`
	RecentLen uint8  `json:"recent_len"`
	Incumbent bool   `json:"incumbent"`
	LastTurn  int64  `json:"last_turn"`
}

// PartnerRecord stores bounded, transcript-free collaboration counts for one (domain, peer) pair.
type PartnerRecord struct {
	Domain        string `json:"domain"`
	PeerID        string `json:"peer_id"`
	Wins          int64  `json:"wins"`
	Losses        int64  `json:"losses"`
	SlowStreak    int    `json:"slow_streak"`
	Credit        int    `json:"credit"`
	Archived      bool   `json:"archived"`
	Vetoed        bool   `json:"vetoed"`
	EvidenceMilli int64  `json:"evidence_milli"`
}

// Snapshot is an immutable, SHA-256 content-addressed count ledger.
type Snapshot struct {
	Schema   string              `json:"schema"`
	Room     string              `json:"room"`
	Previous *string             `json:"previous"`
	Epoch    uint64              `json:"epoch"`
	Records  []DomainModelRecord `json:"records"`
	Partners []PartnerRecord     `json:"partners"`
	Registry string              `json:"registry"`
}

// ValidToken reports whether s is a safe, bounded discrete identifier without
// whitespace, prompts, or transcript text.
func ValidToken(s string) bool {
	return tokenRe.MatchString(s)
}

func sha256Hex(raw []byte) string {
	return fmt.Sprintf("%x", sha256.Sum256(raw))
}

func computeRegistryDigest(recs []DomainModelRecord, partners []PartnerRecord) string {
	ids := make([]string, 0, len(recs)+len(partners))
	seen := make(map[string]bool, len(recs)+len(partners))
	add := func(s string) {
		if !seen[s] {
			seen[s] = true
			ids = append(ids, s)
		}
	}
	for _, r := range recs {
		add("m:" + r.Domain + "/" + r.Model)
	}
	for _, p := range partners {
		add("p:" + p.Domain + "/" + p.PeerID)
	}
	slices.Sort(ids)
	raw, _ := json.Marshal(ids)
	return sha256Hex(raw)
}

func prepareSnapshot(room, previous string, epoch uint64, recs []DomainModelRecord, partners []PartnerRecord) (Snapshot, []byte, string, error) {
	if !roomNameRe.MatchString(room) {
		return Snapshot{}, nil, "", errors.New("memrouting: invalid room name")
	}
	var prevPtr *string
	if previous != "" {
		if !digestRe.MatchString(previous) {
			return Snapshot{}, nil, "", errors.New("memrouting: invalid previous digest pin")
		}
		p := previous
		prevPtr = &p
	}
	sortedRecs := slices.Clone(recs)
	if sortedRecs == nil {
		sortedRecs = make([]DomainModelRecord, 0)
	}
	slices.SortFunc(sortedRecs, func(a, b DomainModelRecord) int {
		if a.Domain != b.Domain {
			return strings.Compare(a.Domain, b.Domain)
		}
		return strings.Compare(a.Model, b.Model)
	})
	sortedPartners := slices.Clone(partners)
	if sortedPartners == nil {
		sortedPartners = make([]PartnerRecord, 0)
	}
	slices.SortFunc(sortedPartners, func(a, b PartnerRecord) int {
		if a.Domain != b.Domain {
			return strings.Compare(a.Domain, b.Domain)
		}
		return strings.Compare(a.PeerID, b.PeerID)
	})
	s := Snapshot{
		Schema:   SnapshotSchema,
		Room:     room,
		Previous: prevPtr,
		Epoch:    epoch,
		Records:  sortedRecs,
		Partners: sortedPartners,
		Registry: computeRegistryDigest(sortedRecs, sortedPartners),
	}
	if err := validateSnapshot(s, room); err != nil {
		return Snapshot{}, nil, "", err
	}
	raw, err := json.Marshal(s)
	if err != nil {
		return Snapshot{}, nil, "", err
	}
	if len(raw) > MaxSnapshotBytes {
		return Snapshot{}, nil, "", errors.New("memrouting: snapshot exceeds size bound")
	}
	return s, raw, sha256Hex(raw), nil
}

func validateSnapshot(s Snapshot, room string) error {
	if s.Schema != SnapshotSchema || !roomNameRe.MatchString(room) || s.Room != room {
		return errors.New("memrouting: unsupported snapshot schema or room")
	}
	if s.Previous != nil && !digestRe.MatchString(*s.Previous) {
		return errors.New("memrouting: invalid previous digest")
	}
	if s.Records == nil || s.Partners == nil || len(s.Records) > MaxSnapshotRecords || len(s.Partners) > MaxSnapshotPartners {
		return errors.New("memrouting: invalid snapshot record collection")
	}
	for i, r := range s.Records {
		if !ValidToken(r.Domain) || !ValidToken(r.Model) {
			return errors.New("memrouting: invalid domain or model identifier")
		}
		if r.Total < 0 || r.Total > maxOutcomeCount || r.Hits < 0 || r.Hits > r.Total || r.LastTurn < 0 {
			return errors.New("memrouting: invalid domain outcome counters")
		}
		if r.RecentLen > 16 || int64(r.RecentLen) > r.Total {
			return errors.New("memrouting: invalid recent-16 window length")
		}
		if r.RecentLen < 16 && (r.Tail16>>r.RecentLen) != 0 {
			return errors.New("memrouting: noncanonical tail16 bits outside recent_len")
		}
		if int64(bits.OnesCount16(r.Tail16)) > r.Hits {
			return errors.New("memrouting: tail16 hits exceed lifetime hits")
		}
		if i > 0 {
			prev := s.Records[i-1]
			if prev.Domain > r.Domain || (prev.Domain == r.Domain && prev.Model >= r.Model) {
				return errors.New("memrouting: unsorted or duplicate domain record")
			}
		}
	}
	for i, p := range s.Partners {
		if !ValidToken(p.Domain) || !ValidToken(p.PeerID) {
			return errors.New("memrouting: invalid partner identifier")
		}
		if p.Wins < 0 || p.Wins > maxOutcomeCount || p.Losses < 0 || p.Losses > maxOutcomeCount || p.SlowStreak < 0 || p.Credit < 0 || p.Credit > 8 {
			return errors.New("memrouting: invalid partner counters")
		}
		if p.EvidenceMilli < 1000 || p.EvidenceMilli > maxEvidenceM {
			return errors.New("memrouting: partner evidence out of bounds")
		}
		if i > 0 {
			prev := s.Partners[i-1]
			if prev.Domain > p.Domain || (prev.Domain == p.Domain && prev.PeerID >= p.PeerID) {
				return errors.New("memrouting: unsorted or duplicate partner record")
			}
		}
	}
	if !digestRe.MatchString(s.Registry) || s.Registry != computeRegistryDigest(s.Records, s.Partners) {
		return errors.New("memrouting: registry digest mismatch")
	}
	return nil
}

// PreviewSnapshot computes the canonical SHA-256 version digest without disk I/O.
func PreviewSnapshot(room, previous string, epoch uint64, recs []DomainModelRecord, partners []PartnerRecord) (Snapshot, string, error) {
	s, _, ver, err := prepareSnapshot(room, previous, epoch, recs, partners)
	return s, ver, err
}

// OpenSnapshot reads exactly the pinned SHA-256 snapshot version from root.
// It NEVER reads mutable <room>/current and rejects tampered, duplicate-key,
// unknown-field, oversized, or noncanonical payloads.
func OpenSnapshot(root fs.FS, room, versionPin string) (Snapshot, error) {
	raw, err := pinned.Read(root, room, versionPin, pinned.Options{
		MaxBytes:  MaxSnapshotBytes,
		RoomCheck: roomNameRe.MatchString,
	})
	if err != nil {
		switch {
		case errors.Is(err, pinned.ErrNilFS), errors.Is(err, pinned.ErrInvalidRoom), errors.Is(err, pinned.ErrInvalidPin):
			return Snapshot{}, fmt.Errorf("memrouting: invalid room or missing version pin: %w", err)
		case errors.Is(err, pinned.ErrTooLarge), errors.Is(err, pinned.ErrDigestMismatch):
			return Snapshot{}, fmt.Errorf("memrouting: snapshot digest mismatch or excessive size: %w", err)
		default:
			return Snapshot{}, err
		}
	}
	var s Snapshot
	if err := json.Unmarshal(raw, &s); err != nil {
		return Snapshot{}, fmt.Errorf("memrouting: corrupt snapshot: %w", err)
	}
	canonical, err := json.Marshal(s)
	if err != nil || !bytes.Equal(canonical, raw) {
		return Snapshot{}, errors.New("memrouting: noncanonical snapshot payload")
	}
	if err := validateSnapshot(s, room); err != nil {
		return Snapshot{}, err
	}
	return s, nil
}

// SealSnapshot atomically writes a canonical SHA-256 count snapshot under dir/room
// using compare-and-swap against expectedPrev.
func SealSnapshot(dir, room, expectedPrev string, epoch uint64, recs []DomainModelRecord, partners []PartnerRecord) (version string, err error) {
	if dir == "" || !roomNameRe.MatchString(room) || (expectedPrev != "" && !digestRe.MatchString(expectedPrev)) {
		return "", errors.New("memrouting: invalid directory, room, or base version")
	}
	_, raw, sealedVersion, err := prepareSnapshot(room, expectedPrev, epoch, recs, partners)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return "", err
	}
	defer root.Close()
	if err := root.Mkdir(room, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return "", err
	}
	info, err := root.Lstat(room)
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", errors.New("memrouting: invalid room directory")
	}
	lock := room + "/.publishing"
	if err := root.Mkdir(lock, 0o700); err != nil {
		return "", fmt.Errorf("memrouting: acquire publisher lock: %w", err)
	}
	defer func() {
		if rerr := root.Remove(lock); rerr != nil {
			err = errors.Join(err, fmt.Errorf("memrouting: release publisher lock: %w", rerr))
		}
	}()

	cur, err := currentFromRoot(root, room)
	if err != nil {
		return "", err
	}
	if cur != expectedPrev {
		return "", errors.New("memrouting: stale base snapshot")
	}
	for _, file := range []struct {
		name string
		data []byte
	}{
		{sealedVersion + ".json", raw},
		{"current", []byte(sealedVersion)},
	} {
		if err := replaceInRoot(root, lock+"/next", room+"/"+file.name, file.data); err != nil {
			return "", err
		}
	}
	return sealedVersion, nil
}

// RecoverLock cleans up an abandoned <room>/.publishing lock after confirming
// no publisher process is live, then verifies the visible <room>/current
// snapshot digest and schema for consistency. Returns the verified current
// version (or "" if no snapshot became visible prior to interruption).
func RecoverLock(dir, room string) (string, error) {
	if dir == "" || !roomNameRe.MatchString(room) {
		return "", errors.New("memrouting: invalid directory or room")
	}
	root, err := os.OpenRoot(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	defer root.Close()

	lock := room + "/.publishing"
	if info, lerr := root.Lstat(lock); lerr == nil {
		if !info.IsDir() {
			return "", errors.New("memrouting: invalid publisher lock entry")
		}
		if rerr := root.Remove(lock + "/next"); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
			return "", fmt.Errorf("memrouting: remove staged lock temp file: %w", rerr)
		}
		if rerr := root.Remove(lock); rerr != nil {
			return "", fmt.Errorf("memrouting: remove abandoned publisher lock: %w", rerr)
		}
	} else if !errors.Is(lerr, fs.ErrNotExist) {
		return "", lerr
	}

	cur, err := currentFromRoot(root, room)
	if err != nil {
		return "", err
	}
	if cur == "" {
		return "", nil
	}
	if _, err := OpenSnapshot(root.FS(), room, cur); err != nil {
		return "", fmt.Errorf("memrouting: verify recovered snapshot %s: %w", cur, err)
	}
	return cur, nil
}

// CurrentVersion reads the mutable <room>/current pointer for compare-and-swap
// publishers only. Readers MUST pass an explicit trusted pin to OpenSnapshot.
func CurrentVersion(dir, room string) (string, error) {
	if dir == "" || !roomNameRe.MatchString(room) {
		return "", errors.New("memrouting: invalid directory or room")
	}
	root, err := os.OpenRoot(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	defer root.Close()
	return currentFromRoot(root, room)
}

func currentFromRoot(root *os.Root, room string) (string, error) {
	info, err := root.Lstat(room + "/current")
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || info.Size() > 64 {
		return "", errors.New("memrouting: invalid current pointer")
	}
	f, err := root.Open(room + "/current")
	if err != nil {
		return "", err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, 65))
	if err != nil {
		return "", err
	}
	if !digestRe.Match(raw) {
		return "", errors.New("memrouting: invalid current version digest")
	}
	return string(raw), nil
}

func replaceInRoot(root *os.Root, tmp, dest string, data []byte) error {
	f, err := root.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer root.Remove(tmp)
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	return root.Rename(tmp, dest)
}

// OpenTellSnapshot opens a pinned 27-counter Memoria tell-abc-v1 snapshot
// read-only, rejecting symlinks, mutable pointers, and digest mismatches.
func OpenTellSnapshot(root fs.FS, room, versionPin string) (*memoria.Reader, error) {
	if root == nil {
		return nil, errors.New("memrouting: missing snapshot filesystem")
	}
	return memoria.Open(root, room, versionPin)
}
