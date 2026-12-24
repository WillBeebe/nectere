package bridge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"sync"

	"github.com/WillBeebe/nectere/v2/cogitamus/memread"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/modeldir"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// ArchiveSchemaV1 identifies serialized signed bridge replay archives.
	ArchiveSchemaV1 = "nectere.resilience.bridge.archive/v1"

	archiveSignDomain = "nectere/resilience/bridge/archive/v1"
)

// ArchiveEntry records one canonical recall turn for offline Mode 3 replay.
type ArchiveEntry struct {
	RequestDigest string         `json:"request_digest"`
	Scope         string         `json:"scope"`
	Agent         string         `json:"agent"`
	Query         memread.Query  `json:"query"`
	Response      RecallResponse `json:"response"`
}

// Archive is a Nexum-signed offline replay archive of Memoria recall turns.
type Archive struct {
	Schema    string         `json:"schema"`
	Scope     string         `json:"scope"`
	Rooms     []string       `json:"rooms"`
	Entries   []ArchiveEntry `json:"entries"`
	Signer    nex.Public     `json:"signer"`
	Signature []byte         `json:"signature"`
}

type unsignedArchive struct {
	Schema  string         `json:"schema"`
	Scope   string         `json:"scope"`
	Rooms   []string       `json:"rooms"`
	Entries []ArchiveEntry `json:"entries"`
	Signer  nex.Public     `json:"signer"`
}

func (a *Archive) unsigned() unsignedArchive {
	return unsignedArchive{
		Schema:  a.Schema,
		Scope:   a.Scope,
		Rooms:   a.Rooms,
		Entries: a.Entries,
		Signer:  a.Signer,
	}
}

// NewArchive creates an empty unsigned Archive for scope and sorted rooms.
func NewArchive(scope string, rooms []string) (*Archive, error) {
	if !memread.ValidScope(scope) || len(rooms) == 0 {
		return nil, fmt.Errorf("%w: invalid scope or empty rooms", ErrArchiveInvalid)
	}
	cp := slices.Clone(rooms)
	slices.Sort(cp)
	for i := 1; i < len(cp); i++ {
		if cp[i] == cp[i-1] {
			return nil, fmt.Errorf("%w: duplicate room %q", ErrArchiveInvalid, cp[i])
		}
	}
	return &Archive{
		Schema: ArchiveSchemaV1,
		Scope:  scope,
		Rooms:  cp,
	}, nil
}

// Record appends a recall turn to the archive before sealing.
func (a *Archive) Record(agent string, q memread.Query, resp RecallResponse) error {
	if a == nil {
		return ErrArchiveInvalid
	}
	qCopy := q
	qCopy.Rooms = slices.Clone(q.Rooms)
	slices.Sort(qCopy.Rooms)
	reqDig := CanonicalRequestDigest(a.Scope, agent, qCopy)
	a.Entries = append(a.Entries, ArchiveEntry{
		RequestDigest: reqDig,
		Scope:         a.Scope,
		Agent:         agent,
		Query:         qCopy,
		Response:      resp.Clone(),
	})
	return nil
}

// Seal signs the archive with signer using Nexum domain separation.
func (a *Archive) Seal(signer nex.Identity) error {
	if a == nil {
		return ErrArchiveInvalid
	}
	pub, err := signer.Public()
	if err != nil {
		return fmt.Errorf("%w: signer public key: %v", ErrArchiveInvalid, err)
	}
	a.Schema = ArchiveSchemaV1
	a.Signer = pub
	a.Signature = nex.Sign(signer, archiveSignDomain, a.unsigned())
	return nil
}

// Verify checks the archive schema, Nexum signature, every entry's canonical
// request/response digests, and enforces strict ModelPin (ModelID & CardDigest)
// pinning on every entry.
func (a *Archive) Verify(expectedSigner nex.Public, pin ModelPin) error {
	if a == nil {
		return fmt.Errorf("%w: nil archive", ErrArchiveInvalid)
	}
	if a.Schema != ArchiveSchemaV1 {
		return fmt.Errorf("%w: invalid schema %q", ErrArchiveInvalid, a.Schema)
	}
	if !memread.ValidScope(a.Scope) || len(a.Rooms) == 0 {
		return fmt.Errorf("%w: invalid scope or empty rooms", ErrArchiveInvalid)
	}
	allowedRooms := slices.Clone(a.Rooms)
	slices.Sort(allowedRooms)
	for i, rm := range allowedRooms {
		if rm == "" || (i > 0 && allowedRooms[i-1] == rm) {
			return fmt.Errorf("%w: invalid or duplicate archive room %q", ErrArchiveInvalid, rm)
		}
	}
	if len(a.Signer.Signing) == 0 || len(a.Signature) == 0 {
		return fmt.Errorf("%w: missing signer or signature", ErrArchiveInvalid)
	}
	if len(expectedSigner.Signing) > 0 && !bytes.Equal(a.Signer.Signing, expectedSigner.Signing) {
		return fmt.Errorf("%w: signer key mismatch", ErrArchiveInvalid)
	}
	if err := nex.Verify(a.Signer, archiveSignDomain, a.unsigned(), a.Signature); err != nil {
		return fmt.Errorf("%w: signature verification failed: %v", ErrArchiveInvalid, err)
	}

	seen := make(map[string]string, len(a.Entries))
	for i, e := range a.Entries {
		if e.Scope != a.Scope {
			return fmt.Errorf("%w: entry[%d] scope %q != %q", ErrArchiveInvalid, i, e.Scope, a.Scope)
		}
		if e.Query.Flat || len(e.Query.Rooms) == 0 {
			return fmt.Errorf("%w: entry[%d] invalid query rooms", ErrArchiveInvalid, i)
		}
		qRooms := slices.Clone(e.Query.Rooms)
		slices.Sort(qRooms)
		for j, rm := range qRooms {
			if _, ok := slices.BinarySearch(allowedRooms, rm); !ok || (j > 0 && qRooms[j-1] == rm) {
				return fmt.Errorf("%w: entry[%d] room %q outside archive rooms", ErrArchiveInvalid, i, rm)
			}
		}
		wantReq := CanonicalRequestDigest(e.Scope, e.Agent, e.Query)
		if e.RequestDigest != wantReq {
			return fmt.Errorf("%w: entry[%d] request_digest mismatch", ErrArchiveInvalid, i)
		}
		if e.Response.Schema != WireSchemaV1 || e.Response.Scope != a.Scope {
			return fmt.Errorf("%w: entry[%d] invalid response schema or scope", ErrArchiveInvalid, i)
		}
		if err := pin.VerifyReply(e.Response.ModelReply); err != nil {
			return fmt.Errorf("entry[%d]: %w", i, err)
		}
		if e.Response.ModelReply != nil {
			inv := BuildModelInvocation(e.Scope, e.Query, e.Response.Result.Hits, e.Response.ModelReply.ModelID)
			if err := modeldir.VerifyReplyDigests(inv, *e.Response.ModelReply); err != nil {
				return fmt.Errorf("%w: entry[%d] model reply digest invalid: %v", ErrArchiveInvalid, i, err)
			}
		}
		wantRec := ComputeResponseReceipt(e.Scope, e.RequestDigest, e.Response.Result, e.Response.ModelReply, e.Response.TokensCharged, e.Response.ErrorCode)
		if e.Response.ReceiptDigest != wantRec {
			return fmt.Errorf("%w: entry[%d] receipt_digest mismatch", ErrArchiveInvalid, i)
		}
		if prev, ok := seen[e.RequestDigest]; ok && prev != e.Response.ReceiptDigest {
			return fmt.Errorf("%w: entry[%d] conflicting duplicate request_digest", ErrArchiveInvalid, i)
		}
		seen[e.RequestDigest] = e.Response.ReceiptDigest
	}
	return nil
}

// MarshalJSONBytes encodes the archive to JSON.
func (a *Archive) MarshalJSONBytes() ([]byte, error) {
	return json.Marshal(a)
}

// UnmarshalArchive strictly decodes an Archive from JSON without verifying.
// Call Verify before trusting the archive.
func UnmarshalArchive(data []byte) (*Archive, error) {
	var a Archive
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&a); err != nil {
		return nil, fmt.Errorf("%w: decode archive: %v", ErrArchiveInvalid, err)
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, fmt.Errorf("%w: unauthenticated trailing data after archive JSON", ErrArchiveInvalid)
	}
	return &a, nil
}

// replayBackend serves Mode 3 disconnected replay with zero live Memoria peer,
// backed by a verified signed Archive and optional modeldir.ReplayAdapter.
type replayBackend struct {
	scope   string
	rooms   []string
	entries map[string]ArchiveEntry
	replay  *modeldir.ReplayAdapter
	pin     ModelPin

	mu     sync.Mutex
	ended  bool
	closed bool
}

func newReplayBackend(arch *Archive, expectedSigner nex.Public, replay *modeldir.ReplayAdapter, pin ModelPin) (*replayBackend, error) {
	if err := arch.Verify(expectedSigner, pin); err != nil {
		return nil, err
	}
	entries := make(map[string]ArchiveEntry, len(arch.Entries))
	for _, e := range arch.Entries {
		entries[e.RequestDigest] = ArchiveEntry{
			RequestDigest: e.RequestDigest,
			Scope:         e.Scope,
			Agent:         e.Agent,
			Query:         e.Query,
			Response:      e.Response.Clone(),
		}
	}
	return &replayBackend{
		scope:   arch.Scope,
		rooms:   slices.Clone(arch.Rooms),
		entries: entries,
		replay:  replay,
		pin:     pin,
	}, nil
}

func (b *replayBackend) Scope() string   { return b.scope }
func (b *replayBackend) Rooms() []string { return slices.Clone(b.rooms) }

func (b *replayBackend) Recall(ctx context.Context, scope, agent string, q memread.Query) (RecallResponse, error) {
	if err := ctx.Err(); err != nil {
		return RecallResponse{}, err
	}
	b.mu.Lock()
	ended := b.ended || b.closed
	b.mu.Unlock()
	if ended {
		return RecallResponse{}, ErrRunEnded
	}
	if scope != b.scope {
		return RecallResponse{}, ErrScopeMismatch
	}
	reqDig := CanonicalRequestDigest(scope, agent, q)
	entry, ok := b.entries[reqDig]
	if !ok {
		return RecallResponse{}, fmt.Errorf("%w: request %s", ErrArchiveMiss, reqDig)
	}
	resp := entry.Response.Clone()
	if resp.ErrorCode != "" {
		return RecallResponse{}, fmt.Errorf("%w: archived peer rejection (%s)", ErrDenied, resp.ErrorCode)
	}
	if b.replay != nil && resp.ModelReply != nil {
		inv := BuildModelInvocation(scope, q, resp.Result.Hits, resp.ModelReply.ModelID)
		replayed, err := b.replay.Invoke(ctx, inv)
		if err != nil {
			return RecallResponse{}, err
		}
		if err := b.pin.VerifyReply(&replayed); err != nil {
			return RecallResponse{}, err
		}
		if err := modeldir.VerifyReplyDigests(inv, replayed); err != nil {
			return RecallResponse{}, fmt.Errorf("%w: replay adapter digest invalid: %v", ErrArchiveInvalid, err)
		}
		if replayed.ReceiptDigest != resp.ModelReply.ReceiptDigest ||
			replayed.InputDigest != resp.ModelReply.InputDigest ||
			replayed.OutputDigest != resp.ModelReply.OutputDigest ||
			replayed.ModelID != resp.ModelReply.ModelID ||
			replayed.CardDigest != resp.ModelReply.CardDigest {
			return RecallResponse{}, fmt.Errorf("%w: replay adapter receipt mismatch", ErrArchiveInvalid)
		}
		resp.ModelReply = &replayed
	} else if err := b.pin.VerifyReply(resp.ModelReply); err != nil {
		return RecallResponse{}, err
	}
	return resp, nil
}

func (b *replayBackend) Finish(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ended || b.closed {
		return ErrRunEnded
	}
	b.ended = true
	return nil
}

func (b *replayBackend) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	b.ended = true
	return nil
}
