// Package memoria reads immutable Memoria snapshots for Cogitamus.
// Memoria's shared.fari and publisher own the schema and learning rules.
// Only a trusted publisher can establish the origin of observed outcomes.
package memoria

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"regexp"

	"github.com/WillBeebe/memoria/pinned"
)

// Schema is the digest of the supported shared.fari program.
const Schema = "tell-abc-v1-eaf8b3fb40684c9f6c4bd9aa15f3c431c1500c30dce6e5c6a5483dd3afb5388f"

var roomName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)
var digest = regexp.MustCompile(`^[0-9a-f]{64}$`)

type snapshot struct {
	Schema   string  `json:"schema"`
	Group    string  `json:"group"`
	Previous *string `json:"previous"`
	Writers  int     `json:"writers"`
	Counts   []int   `json:"counts"`
	Registry string  `json:"registry"`
}

// Reader owns a validated snapshot. All queries can run concurrently.
type Reader struct {
	bank    snapshot
	version string
}

// Open reads exactly the requested version. It never follows the current
// pointer. Pass a trusted pin independently of the snapshot directory.
func Open(root fs.FS, room, version string) (*Reader, error) {
	raw, err := pinned.Read(root, room, version, pinned.Options{
		MaxBytes:  pinned.DefaultMaxBytes,
		RoomCheck: roomName.MatchString,
	})
	if err != nil {
		switch {
		case errors.Is(err, pinned.ErrNilFS), errors.Is(err, pinned.ErrInvalidRoom), errors.Is(err, pinned.ErrInvalidPin):
			return nil, fmt.Errorf("memoria: invalid room or missing version pin: %w", err)
		case errors.Is(err, pinned.ErrTooLarge), errors.Is(err, pinned.ErrDigestMismatch):
			return nil, fmt.Errorf("memoria: snapshot digest mismatch or excessive size: %w", err)
		default:
			return nil, err
		}
	}
	var s snapshot
	if err := json.Unmarshal(raw, &s); err != nil {
		return nil, fmt.Errorf("memoria: %w", err)
	}
	// The publisher emits one canonical JSON object. Round-trip also rejects
	// duplicate keys, unknown fields and null counters.
	canonical, err := json.Marshal(s)
	if err != nil || !bytes.Equal(canonical, raw) || s.Schema != Schema || s.Group != room ||
		!digest.MatchString(s.Registry) || (s.Previous != nil && !digest.MatchString(*s.Previous)) {
		return nil, errors.New("memoria: unsupported snapshot or wrong room")
	}
	if s.Writers < 1 || s.Writers > 1_000_000 || len(s.Counts) != 27 {
		return nil, errors.New("memoria: invalid writer or cell count")
	}
	total := 0
	for _, n := range s.Counts {
		if n < 0 || n > 12_000_000 {
			return nil, errors.New("memoria: invalid counter")
		}
		total += n
	}
	if total != 12*s.Writers {
		return nil, errors.New("memoria: inconsistent evidence total")
	}
	return &Reader{bank: s, version: version}, nil
}

// Forecast keeps provenance with the estimate. A tied prediction is null.
type Forecast struct {
	Group         string     `json:"group"`
	Version       string     `json:"version"`
	Writers       int        `json:"writers"`
	Evidence      int        `json:"evidence"`
	Counts        [3]int     `json:"counts"`
	Probabilities [3]float64 `json:"probabilities"`
	Prediction    *string    `json:"prediction"`
}

// Query uses the same two-symbol address and unit prior as shared.fari.
func (r *Reader) Query(a, b int) (Forecast, error) {
	if r == nil || r.bank.Writers == 0 || a < 0 || a > 2 || b < 0 || b > 2 {
		return Forecast{}, errors.New("memoria: uninitialized reader or invalid context")
	}
	i := 3 * (3*a + b)
	f := Forecast{Group: r.bank.Group, Version: r.version, Writers: r.bank.Writers, Counts: [3]int(r.bank.Counts[i : i+3])}
	f.Evidence = f.Counts[0] + f.Counts[1] + f.Counts[2]
	for k, n := range f.Counts {
		f.Probabilities[k] = float64(n+1) / float64(f.Evidence+3)
		if n > f.Counts[(k+1)%3] && n > f.Counts[(k+2)%3] {
			label := string("ABC"[k])
			f.Prediction = &label
		}
	}
	return f, nil
}
