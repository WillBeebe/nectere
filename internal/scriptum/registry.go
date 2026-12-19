// Package scriptum composes signed edits of one existing text file. Only an
// accepted Nexum handoff can publish a sealed draft.
package scriptum

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nexum/v3/decision"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	maxEdits   = 1024
	maxPayload = 4 << 20
	maxWriters = 64
)

var (
	ErrConflict = errors.New("scriptum: conflicting edit or unknown revision, read the current draft")
	ErrSealed   = errors.New("scriptum: draft already sealed")
	ErrMismatch = errors.New("scriptum: evidence does not match the pinned revision")
)

// Edit replaces Before at a byte offset in Revision. Empty Before inserts and
// empty After deletes. A caller must supply the exact bytes it observed.
type Edit struct {
	Revision string `json:"revision"`
	Offset   int    `json:"offset"`
	Before   string `json:"before"`
	After    string `json:"after"`
	Reason   string `json:"reason"`
}

// Span covers [Start, End). Imported bytes have no claimed signer.
type Span struct {
	Start      int    `json:"start"`
	End        int    `json:"end"`
	Author     string `json:"author,omitempty"`
	Decision   string `json:"decision,omitempty"`
	Checkpoint string `json:"checkpoint,omitempty"`
}

// Decision exposes the signed reason and its links without requiring clients
// to decode a stream. Previous follows the author. Parents follow replaced code.
type Decision struct {
	FariID   string   `json:"fari_id,omitempty"`
	Author   string   `json:"author"`
	Reason   string   `json:"reason"`
	Previous string   `json:"previous,omitempty"`
	Parents  []string `json:"parents,omitempty"`
}

type Snapshot struct {
	Path      string              `json:"path"`
	Revision  string              `json:"revision"`
	Text      string              `json:"text"`
	Spans     []Span              `json:"spans"`
	Decisions map[string]Decision `json:"decisions"`
	Patch     string              `json:"patch"`
	Sealed    bool                `json:"sealed"`
	Conflicts []string            `json:"conflicts,omitempty"`
	Pending   map[string]Edit     `json:"pending,omitempty"`
}

type plan struct {
	Nonce      string       `json:"nonce"`
	Path       string       `json:"path"`
	Base       string       `json:"base_sha256"`
	TaskID     string       `json:"task_id"`
	Generation uint64       `json:"generation"`
	Writers    []nex.Public `json:"writers"`
	Replicated bool         `json:"replicated,omitempty"`
}

type event struct {
	Head string        `json:"head"`
	Edit Edit          `json:"edit"`
	Node decision.Node `json:"node"`
	Fari *Citation     `json:"fari,omitempty"`
}

// Each delta records coordinates in the version immediately before that edit.
// This permits rebasing from any draft without retaining full intermediate files.
type delta struct {
	start, end, added                int
	author, decision, reason, fariID string
}

// A piece points into immutable base or replacement text. Splitting one
// preserves both its backing bytes and its original signed attribution.
type piece struct {
	Span
	text string
}

type draft struct {
	plan       plan
	ledger     string
	graph      *decision.Graph
	base, head string
	size       int
	pieces     []piece
	versions   map[string]int
	history    []delta
	payload    int
	// A contested round withholds all its edits until the integrator signs
	// one resolution against the last common text.
	pending map[string]Edit
}

type Registry struct {
	mu      sync.Mutex
	d       *draft
	streams map[string]*nex.StreamingWorkReport
	sealed  *Submission
	landed  bool
	rounds  []round
}

func digest(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])
}

// New pins a task generation, path, exact checkout bytes and invited signers.
// The first writer holds the task lease and submits the combined patch.
// The registry never retains private keys or touches the workspace during editing.
func New(path, base, taskID string, generation uint64, writers []nex.Public) (*Registry, error) {
	return newRegistry(path, base, taskID, generation, writers, false)
}

func newRegistry(path, base, taskID string, generation uint64, writers []nex.Public, replicated bool) (*Registry, error) {
	if len(writers) > maxWriters {
		return nil, errors.New("scriptum: too many writers")
	}
	p := plan{Nonce: rand.Text(), Path: path, Base: digest(base), TaskID: taskID, Generation: generation, Replicated: replicated}
	for _, pub := range writers {
		p.Writers = append(p.Writers, nex.Public{Signing: slices.Clone(pub.Signing), Encryption: slices.Clone(pub.Encryption)})
	}
	d, err := newDraft(p, base)
	if err != nil {
		return nil, err
	}
	return &Registry{d: d, streams: make(map[string]*nex.StreamingWorkReport)}, nil
}

func newDraft(p plan, base string) (*draft, error) {
	if err := validatePath(p.Path); err != nil {
		return nil, err
	}
	if err := validateText(base); err != nil {
		return nil, err
	}
	if p.Base != digest(base) || p.Nonce == "" || p.Generation == 0 || len(p.Writers) > maxWriters ||
		(p.Replicated && (len(p.Writers) < minReplicaCount || len(p.Writers) > maxReplicaCount)) ||
		len(p.TaskID) != 64 || strings.ToLower(p.TaskID) != p.TaskID {
		return nil, ErrMismatch
	}
	if _, err := hex.DecodeString(p.TaskID); err != nil {
		return nil, ErrMismatch
	}
	ledger := nex.Hash([2]string{"nectere/scriptum/v1", nex.Hash(p)})
	g, err := decision.New(ledger, p.Writers)
	if err != nil {
		return nil, err
	}
	d := &draft{plan: p, ledger: ledger, graph: g, base: base, size: len(base), head: ledger, versions: map[string]int{ledger: 0}}
	if base != "" {
		d.pieces = []piece{{Span{End: len(base)}, base}}
	}
	return d, nil
}

func (r *Registry) Read() Snapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.d.snapshot(r.sealed != nil)
}

// Knows checks the graph without rendering the file or generating a patch.
func (r *Registry) Knows(_ string, id string, pending bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if pending {
		_, ok := r.d.pending[id]
		return ok
	}
	_, ok := r.d.graph.Node(id)
	return ok
}

func (d *draft) snapshot(sealed bool) Snapshot {
	decisions := make(map[string]Decision, len(d.history))
	var conflicts []string
	var pending map[string]Edit
	for _, h := range d.history {
		node, _ := d.graph.Node(h.decision)
		decisions[h.decision] = Decision{Author: h.author, Reason: h.reason, FariID: h.fariID, Previous: node.Record.Previous, Parents: node.Record.Parents}
		if e, ok := d.pending[h.decision]; ok {
			if pending == nil {
				pending = make(map[string]Edit)
			}
			conflicts = append(conflicts, h.decision)
			pending[h.decision] = e
		}
	}
	var text strings.Builder
	text.Grow(d.size)
	spans := make([]Span, len(d.pieces))
	for i, p := range d.pieces {
		text.WriteString(p.text)
		spans[i] = p.Span
	}
	return Snapshot{Path: d.plan.Path, Revision: d.head, Text: text.String(), Spans: spans,
		Decisions: decisions, Patch: unifiedDiff(d.plan.Path, d.base, text.String()), Sealed: sealed,
		Conflicts: conflicts, Pending: pending}
}

// Compare the preimage across pieces without flattening the draft. Both
// strings in an edit are valid UTF-8, so matching from a rune boundary also
// guarantees the end of the replacement is a rune boundary.
func (d *draft) matches(pos int, before string) bool {
	if pos < 0 || pos+len(before) > d.size {
		return false
	}
	for _, p := range d.pieces {
		if p.End <= pos {
			continue
		}
		part := p.text[pos-p.Start:]
		if !utf8.RuneStart(part[0]) {
			return false
		}
		n := min(len(before), len(part))
		if part[:n] != before[:n] {
			return false
		}
		before = before[n:]
		if before == "" {
			return true
		}
		pos += n
	}
	return before == ""
}

// locate translates an earlier position through disjoint changes only.
// Two insertions at the same point are ambiguous. A replacement adjacent
// to an earlier edit retains its original left/right ordering.
func (d *draft) locate(e Edit) (int, error) {
	idx, ok := d.versions[e.Revision]
	if !ok || e.Offset < 0 || e.Offset > maxFileBytes {
		return 0, ErrConflict
	}
	// The owner may explicitly reject every proposal in a disputed round.
	keepCommon := len(d.pending) != 0 && e.Offset == 0 && e.Before == "" && e.After == ""
	if len(d.history) >= maxEdits || (e.Before == e.After && !keepCommon) || strings.TrimSpace(e.Reason) == "" ||
		len(e.Reason) > 4096 || !utf8.ValidString(e.Reason) || validateText(e.Before) != nil || validateText(e.After) != nil {
		return 0, errors.New("scriptum: invalid edit, reason or edit limit")
	}
	change := delta{start: e.Offset, end: e.Offset + len(e.Before), added: len(e.After)}
	for _, h := range d.history[idx:] {
		if !cross(&change, &h) {
			return 0, ErrConflict
		}
	}
	pos := change.start
	if !d.matches(pos, e.Before) {
		return 0, ErrConflict
	}
	if d.size-len(e.Before)+len(e.After) > maxFileBytes {
		return 0, errors.New("scriptum: file size limit")
	}
	return pos, nil
}

// Previous is per signer. Parents cite the decisions whose bytes this splice
// replaces. The signed content also pins the complete interleaving via head.
func (d *draft) record(author string, e Edit, pos int, ref *Citation) decision.Record {
	rec := decision.Record{Ledger: d.ledger, Author: author, Scope: nex.Hash(d.plan.Path),
		Content: nex.Hash([2]string{d.head, nex.Hash(e)}), Previous: d.graph.Head(author)}
	if ref != nil {
		rec.Content = nex.Hash([2]string{rec.Content, nex.Hash(ref)})
	}
	if len(d.pending) > 0 {
		// A resolution depends on every branch, including those it rejects.
		for id, head := range d.graph.Heads() {
			if id != author {
				rec.Parents = append(rec.Parents, head)
			}
		}
	}
	for _, s := range d.pieces {
		if len(e.Before) > 0 && pos < s.End && pos+len(e.Before) > s.Start && s.Decision != "" && s.Decision != rec.Previous {
			rec.Parents = append(rec.Parents, s.Decision)
		}
	}
	slices.Sort(rec.Parents)
	rec.Parents = slices.Compact(rec.Parents)
	return rec
}

// Append admits a single proposal under its own key. Validation failures
// leave both the shared revision and the author's checkpoint chain intact.
func (r *Registry) Append(key nex.Identity, e Edit) (string, error) {
	return r.Propose(key, e, nil, false)
}

// Propose optionally binds a verified Fari reference to the edit.
func (r *Registry) Propose(key nex.Identity, e Edit, ref *Citation, resolve bool) (string, error) {
	if resolve {
		return "", ErrConflict
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.appendLocked(key, e, ref, maxPayload-r.d.payload)
}

func (r *Registry) appendLocked(key nex.Identity, e Edit, ref *Citation, remaining int) (string, error) {
	if r.sealed != nil {
		return "", ErrSealed
	}
	d := r.d
	pos, err := d.locate(e)
	if err != nil {
		return "", err
	}
	pub, err := key.Public()
	if err != nil {
		return "", err
	}
	author := pub.ID()
	n, err := decision.Sign(key, d.record(author, e, pos, ref))
	if err != nil {
		return "", err
	}
	op := event{d.head, e, n, ref}
	raw, err := json.Marshal(op)
	if err != nil {
		return "", err
	}
	if len(raw) > remaining {
		return "", errors.New("scriptum: edit history size limit")
	}
	stream := r.streams[author]
	if stream == nil {
		stream, err = nex.NewStreamingWorkReport(d.plan.TaskID, d.plan.Generation, author)
		if err != nil {
			return "", err
		}
	}
	// Append on a candidate header. Existing checkpoints are immutable.
	candidate := *stream
	cp, err := candidate.AppendCheckpoint(key, raw, "scriptum edit", time.Now())
	if err != nil {
		return "", err
	}
	if err = d.commit(op, pos, cp); err != nil {
		return "", err
	}
	r.streams[author] = &candidate
	return d.head, nil
}

func (d *draft) commit(op event, pos int, cp nex.WorkCheckpoint) error {
	e, n := op.Edit, op.Node
	var fariID string
	if op.Fari != nil {
		if err := d.verifyCitation(op.Fari, cp.WorkerID); err != nil {
			return err
		}
		fariID = op.Fari.Node.ID()
	}
	if err := d.graph.Merge([]decision.Node{n}); err != nil {
		return err
	}
	d.head = cp.CheckpointHash()
	id := n.ID()
	d.splice(e, pos, cp.WorkerID, id, d.head)
	d.payload += len(cp.ChunkBytes)
	d.history = append(d.history, delta{pos, pos + len(e.Before), len(e.After), cp.WorkerID, id, e.Reason, fariID})
	d.versions[d.head] = len(d.history)
	d.pending = nil
	return nil
}

func (d *draft) splice(e Edit, pos int, author, id, checkpoint string) {
	if e.Before == e.After {
		return // preserve existing attribution on a keep-common resolution
	}
	end := pos + len(e.Before)
	// Split only the intersecting ranges. Surviving fragments retain the
	// original proof even as their byte offsets move.
	next := make([]piece, 0, len(d.pieces)+2)
	for _, s := range d.pieces {
		if s.Start >= pos {
			break
		}
		s.End = min(s.End, pos)
		s.text = s.text[:s.End-s.Start]
		next = append(next, s)
	}
	if e.After != "" {
		next = append(next, piece{Span{pos, pos + len(e.After), author, id, checkpoint}, e.After})
	}
	shift := len(e.After) - len(e.Before)
	for _, s := range d.pieces {
		if s.End <= end {
			continue
		}
		s.text = s.text[max(s.Start, end)-s.Start:]
		s.Start = max(s.Start, end) + shift
		s.End += shift
		next = append(next, s)
	}
	d.pieces = next
	d.size += shift
}
