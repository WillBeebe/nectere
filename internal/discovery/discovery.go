// Package discovery applies operator-controlled trust and eligibility to Forum's
// advisory service listings. It does not connect to peers or authorize work.
package discovery

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"time"

	"github.com/WillBeebe/comlink/forum"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

// Input combines separate local trust and untrusted signed directory documents.
// AllowedPeers and Availability are local operator inputs: an absent peer or a
// false availability value denies selection. Watermarks must be retained by the
// caller across runs if cross-run rollback protection is required.
type Input struct {
	Trust        forum.TrustConfig         `json:"trust"`
	Directory    forum.DirectoryDocument   `json:"directory"`
	Watermarks   *forum.WatermarksDocument `json:"watermarks,omitempty"`
	Query        forum.Query               `json:"query"`
	AllowedPeers []string                  `json:"allowed_peers"`
	Availability map[string]bool           `json:"availability"`
	PeerNumbers  map[string]string         `json:"peer_numbers,omitempty"`
}

type result struct {
	Search forum.SearchResult `json:"search"`
	Ingest forum.IngestReport `json:"ingest"`
}

// Discover verifies listings at now and returns a Legatus-compatible Forum
// report. Current local availability must be supplied anew by the caller.
func Discover(input []byte, now time.Time) (_ []byte, err error) {
	defer func() {
		if err != nil {
			telemetry.RecordUsage("forum_error", 1)
			return
		}
		telemetry.RecordUsage("forum_ok", 1)
	}()
	in, err := decodeInput(input)
	if err != nil {
		return nil, err
	}
	found, err := rank(in, now)
	if err != nil {
		return nil, err
	}
	status := forum.StatusOK
	if len(found.Search.Candidates) == 0 || found.Ingest.RejectedCount != 0 {
		status = forum.StatusAttention
	}
	return json.Marshal(forum.NewReport(status, "Verified advisory candidates intersected with local permissions and current availability", *found))
}

func decodeInput(input []byte) (*Input, error) {
	var in Input
	dec := json.NewDecoder(bytes.NewReader(input))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil {
		return nil, fmt.Errorf("discovery: invalid input: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, errors.New("discovery: trailing JSON content")
	}
	return &in, nil
}

func rank(in *Input, now time.Time) (*result, error) {
	if now.IsZero() {
		return nil, errors.New("discovery: missing clock")
	}
	if in.Directory.Schema != forum.DirectorySchemaV1 {
		return nil, fmt.Errorf("discovery: invalid directory schema %q", in.Directory.Schema)
	}
	trust, err := forum.NewTrustStore(in.Trust)
	if err != nil {
		return nil, err
	}
	var opts []forum.Option
	if in.Watermarks != nil {
		if in.Watermarks.Schema != forum.WatermarksSchemaV1 {
			return nil, errors.New("discovery: invalid watermarks schema")
		}
		opts = append(opts, forum.WithWatermarks(in.Watermarks.Revisions))
	}
	dir, err := forum.NewDirectory(trust, opts...)
	if err != nil {
		return nil, err
	}
	// Process each peer's revisions oldest-first, so a newer expired or offline
	// listing supersedes an earlier live listing regardless of input order.
	listings := append([]forum.SignedListing(nil), in.Directory.Listings...)
	sort.SliceStable(listings, func(i, j int) bool {
		a, b := listings[i].Listing, listings[j].Listing
		if a.PeerID != b.PeerID {
			return a.PeerID < b.PeerID
		}
		return a.Revision < b.Revision
	})
	ing := dir.IngestBatch(listings, now)
	for _, rejection := range ing.Rejections {
		// An expired listing deliberately removes any older active listing.
		// Watermark rollbacks and exact replays cannot create an active entry.
		if !errors.Is(rejection.Err, forum.ErrExpired) && !errors.Is(rejection.Err, forum.ErrRollback) && !errors.Is(rejection.Err, forum.ErrReplayRevision) {
			return nil, fmt.Errorf("discovery: rejected listing for %q: %w", rejection.PeerID, rejection.Err)
		}
	}
	q := in.Query
	limit := q.Limit
	q.Limit = 0
	// Preserve invalid values for Forum's validation, while excluding busy/offline.
	if q.MinAvailability == "" || q.MinAvailability == forum.AvailabilityBusy || q.MinAvailability == forum.AvailabilityOffline {
		q.MinAvailability = forum.AvailabilityDegraded
	}
	if q.MinSlots == 0 {
		q.MinSlots = 1
	}
	if limit < 0 {
		return nil, fmt.Errorf("discovery: invalid limit")
	}
	search, err := dir.Search(q, now)
	if err != nil {
		return nil, err
	}
	allow := make(map[string]bool, len(in.AllowedPeers))
	for _, peer := range in.AllowedPeers {
		if peer == "" {
			return nil, errors.New("discovery: empty allowed peer")
		}
		allow[peer] = true
	}
	selected := make([]forum.RankedCandidate, 0, len(search.Candidates))
	for _, candidate := range search.Candidates {
		if allow[candidate.PeerID] && in.Availability[candidate.PeerID] {
			selected = append(selected, candidate)
		}
	}
	search.TotalMatched = len(selected)
	if limit > 0 && len(selected) > limit {
		selected = selected[:limit]
	}
	for i := range selected {
		selected[i].Rank = i + 1
	}
	search.Candidates = selected
	search.Query.Limit = limit
	return &result{Search: search, Ingest: ing}, nil
}

// LiveCandidates returns Forum-ranked, explicitly mapped full Comlink numbers
// intersected with the caller's current eligible live snapshot. The input is
// operator-owned; neither the listing nor a short ID can choose the mapping.
func LiveCandidates(input []byte, live map[string]bool, now time.Time) (_ []string, err error) {
	defer func() {
		if err != nil {
			telemetry.RecordUsage("forum_error", 1)
			return
		}
		telemetry.RecordUsage("forum_ok", 1)
	}()
	in, err := decodeInput(input)
	if err != nil {
		return nil, err
	}
	if len(in.PeerNumbers) == 0 {
		return nil, errors.New("discovery: peer_numbers mapping is required")
	}
	seen := map[string]bool{}
	for peer, number := range in.PeerNumbers {
		if peer == "" || len(number) != 128 {
			return nil, fmt.Errorf("discovery: invalid full Comlink number for %q", peer)
		}
		for _, c := range number {
			if !(c >= '0' && c <= '9') && !(c >= 'a' && c <= 'z') {
				return nil, fmt.Errorf("discovery: invalid full Comlink number for %q", peer)
			}
		}
		if seen[number] {
			return nil, errors.New("discovery: duplicate Comlink number mapping")
		}
		seen[number] = true
	}
	// Enforce both local availability and live mapping before ranking.
	for peer, available := range in.Availability {
		number, mapped := in.PeerNumbers[peer]
		in.Availability[peer] = available && mapped && live[number]
	}
	found, err := rank(in, now)
	if err != nil {
		return nil, err
	}
	numbers := make([]string, 0, len(found.Search.Candidates))
	for _, c := range found.Search.Candidates {
		numbers = append(numbers, in.PeerNumbers[c.PeerID])
	}
	return numbers, nil
}
