package scriptum

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/codex"
	"github.com/WillBeebe/nexum/v3/decision"
	"github.com/WillBeebe/nexum/v3/nex"
)

// RingPlan pins one closed round. Each enrolled writer contributes exactly
// one signed splice against the same base. The first writer holds the lease.
// Distribute the plan out of band, independently of any submission.
type RingPlan struct {
	Nonce      string
	Path       string
	Base       string
	TaskID     string
	Generation uint64
	Writers    []nex.Public
	Witness    nex.Public
	Hosts      []codex.Host
}

const ringDomain = "nectere/scriptum/ring/one-cut/v1"

// RingDraft is an immutable verification context. It holds no signing keys.
type RingDraft struct {
	placement           *codex.Ring
	session, path, base string
	pins                map[string]nex.Public
}

func NewRingDraft(p RingPlan, base string) (*RingDraft, error) {
	var task [32]byte
	if len(p.TaskID) != 64 || strings.ToLower(p.TaskID) != p.TaskID {
		return nil, ErrMismatch
	}
	if _, err := hex.Decode(task[:], []byte(p.TaskID)); err != nil {
		return nil, ErrMismatch
	}
	if validatePath(p.Path) != nil || validateText(base) != nil || p.Base != digest(base) ||
		p.Generation == 0 || p.Nonce == "" || len(p.Nonce) > 256 || !utf8.ValidString(p.Nonce) ||
		len(p.Writers) == 0 || len(p.Writers) > decision.MaxAuthors || p.Witness.Validate() != nil {
		return nil, ErrMismatch
	}
	placement, err := codex.New(p.Hosts)
	if err != nil {
		return nil, err
	}
	session := nex.Hash(struct {
		Domain, Ring string
		Plan         RingPlan
	}{ringDomain, placement.Digest(), p})
	// Nexum rejects duplicate author IDs and aliases of the same signing key.
	if _, err := decision.New(session, p.Writers); err != nil {
		return nil, err
	}
	d := &RingDraft{placement: placement, session: session, path: p.Path, base: base, pins: make(map[string]nex.Public, len(p.Writers))}
	for _, pub := range p.Writers {
		if bytes.Equal(pub.Signing, p.Witness.Signing) {
			return nil, errors.New("scriptum: witness cannot contribute")
		}
		d.pins[pub.ID()] = nex.Public{Signing: slices.Clone(pub.Signing), Encryption: slices.Clone(pub.Encryption)}
	}
	return d, nil
}

func (d *RingDraft) Session() string        { return d.session }
func (d *RingDraft) Placement() *codex.Ring { return d.placement }

type ringEvent struct {
	Edit Edit
	Node decision.Node
	Fari *Citation `json:"Fari,omitempty"`
}

func (d *RingDraft) statement(writer string, e Edit, ref *Citation) (decision.Record, error) {
	if _, ok := d.pins[writer]; !ok || e.Revision != d.session || e.Before == e.After || e.Offset < 0 || e.Offset > len(d.base) ||
		!strings.HasPrefix(d.base[e.Offset:], e.Before) || (e.Offset < len(d.base) && !utf8.RuneStart(d.base[e.Offset])) ||
		validateText(e.Before) != nil || validateText(e.After) != nil || len(e.Reason) > 4096 ||
		strings.TrimSpace(e.Reason) == "" || !utf8.ValidString(e.Reason) {
		return decision.Record{}, ErrConflict
	}
	content := nex.Hash(e)
	if ref != nil {
		// All edits are against the original base. No proposal in this
		// round can depend on another proposal from the same round.
		if ref.Scope.Decision != "" || verifyFrame(ref, writer, d.session, func(id string) (nex.Public, bool) {
			pub, ok := d.pins[id]
			return pub, ok
		}) != nil {
			return decision.Record{}, ErrMismatch
		}
		content = nex.Hash([2]string{content, nex.Hash(ref)})
	}
	return decision.Record{Author: writer, Ledger: d.session, Scope: digest(d.path), Content: content}, nil
}

func (d *RingDraft) Sign(key nex.Identity, e Edit) (codex.Record, error) {
	return d.sign(key, e, nil)
}

func (d *RingDraft) sign(key nex.Identity, e Edit, ref *Citation) (codex.Record, error) {
	pub, err := key.Public()
	if err != nil {
		return codex.Record{}, err
	}
	r, err := d.statement(pub.ID(), e, ref)
	if err != nil {
		return codex.Record{}, err
	}
	node, err := decision.Sign(key, r)
	if err != nil {
		return codex.Record{}, err
	}
	raw, err := json.Marshal(ringEvent{e, node, ref})
	if err != nil || len(raw) > codex.MaxBodyBytes {
		return codex.Record{}, ErrMismatch
	}
	return codex.Record{Writer: pub.ID(), Body: raw}, nil
}

// decode reconstructs the signed intent. This cut has no earlier author
// heads or dependent edits, so even a correctly signed foreign edge fails.
func (d *RingDraft) decode(r codex.Record) (ringEvent, error) {
	var ev ringEvent
	if len(r.Body) > codex.MaxBodyBytes || json.Unmarshal(r.Body, &ev) != nil {
		return ev, ErrMismatch
	}
	record, err := d.statement(r.Writer, ev.Edit, ev.Fari)
	if err != nil {
		return ev, err
	}
	ev.Node.Record = record
	raw, err := json.Marshal(ev)
	if err != nil || !bytes.Equal(raw, r.Body) || ev.Node.Verify(d.pins[r.Writer]) != nil {
		return ev, ErrMismatch
	}
	return ev, nil
}

func (d *RingDraft) Verify(r codex.Record) error {
	_, err := d.decode(r)
	return err
}

type proposed struct {
	event  ringEvent
	id     string
	lo, hi int
}

// Review verifies the storage certificates and every signed splice before
// grouping overlapping ranges. Gaps have even coordinates, bytes have odd
// coordinates. This keeps endpoint inserts separate from replacements.
func (d *RingDraft) Review(entries []codex.Entry) (Snapshot, error) {
	if len(entries) != len(d.pins) {
		return Snapshot{}, ErrMismatch
	}
	out := Snapshot{Path: d.path, Decisions: make(map[string]Decision, len(entries))}
	edits := make([]proposed, 0, len(entries))
	seen := make(map[string]bool, len(entries))
	for _, entry := range entries {
		writer := entry.Record.Writer
		if seen[writer] || d.placement.Verify(d.session, entry) != nil {
			return Snapshot{}, ErrMismatch
		}
		seen[writer] = true
		ev, err := d.decode(entry.Record)
		if err != nil {
			return Snapshot{}, err
		}
		e := ev.Edit
		lo, hi := 2*e.Offset, 2*e.Offset
		if n := len(e.Before); n > 0 {
			lo++
			hi += 2*n - 1
		}
		id := ev.Node.ID()
		edits = append(edits, proposed{ev, id, lo, hi})
		info := Decision{Author: writer, Reason: e.Reason}
		if ev.Fari != nil {
			info.FariID = ev.Fari.Node.ID()
		}
		out.Decisions[id] = info
	}
	sort.Slice(edits, func(i, j int) bool {
		a, b := edits[i], edits[j]
		if a.lo != b.lo {
			return a.lo < b.lo
		}
		if a.hi != b.hi {
			return a.hi < b.hi
		}
		return a.id < b.id
	})
	var buf strings.Builder
	emit := func(text, author, id string) {
		if text == "" {
			return
		}
		start := buf.Len()
		buf.WriteString(text)
		out.Spans = append(out.Spans, Span{Start: start, End: buf.Len(), Author: author, Decision: id})
	}
	ids := make([]string, len(edits))
	for i, p := range edits {
		ids[i] = p.id
	}
	cursor := 0
	for i := 0; i < len(edits); {
		current := edits[i]
		end, right := i+1, current.hi
		for end < len(edits) && edits[end].lo <= right {
			right = max(right, edits[end].hi)
			end++
		}
		if end > i+1 {
			if out.Pending == nil {
				out.Pending = map[string]Edit{}
			}
			for _, p := range edits[i:end] {
				out.Pending[p.id] = p.event.Edit
				out.Conflicts = append(out.Conflicts, p.id)
			}
		} else {
			e := current.event.Edit
			emit(d.base[cursor:e.Offset], "", "")
			emit(e.After, current.event.Node.Record.Author, current.id)
			cursor = e.Offset + len(e.Before)
			if buf.Len() > maxFileBytes {
				return Snapshot{}, ErrMismatch
			}
		}
		i = end
	}
	emit(d.base[cursor:], "", "")
	out.Text = buf.String()
	if err := validateText(out.Text); err != nil {
		return Snapshot{}, err
	}
	out.Patch = unifiedDiff(d.path, d.base, out.Text)
	out.Revision = nex.Hash(struct {
		Session            string
		IDs, Conflicts     []string
		Text, Patch, Spans string
	}{
		d.session, ids, out.Conflicts, digest(out.Text), digest(out.Patch), nex.Hash(out.Spans),
	})
	return out, nil
}

// Confirm signs the revision the caller has independently reviewed.
func (d *RingDraft) Confirm(key nex.Identity, revision string) ([]byte, error) {
	pub, err := key.Public()
	if err != nil {
		return nil, err
	}
	if _, ok := d.pins[pub.ID()]; !ok || len(revision) != 64 {
		return nil, ErrMismatch
	}
	return nex.Sign(key, ringDomain+"/close", [2]string{d.session, revision}), nil
}

type ringEvidence struct {
	Session, Revision string
	Entries           []codex.Entry
	Seals             map[string][]byte
	Plan              *RingPlan `json:"Plan,omitempty"`
}

func (d *RingDraft) checkSeals(view Snapshot, seals map[string][]byte) error {
	if len(view.Conflicts) != 0 || view.Patch == "" {
		return ErrConflict
	}
	if len(seals) != len(d.pins) {
		return ErrMismatch
	}
	for id, pub := range d.pins {
		if nex.Verify(pub, ringDomain+"/close", [2]string{d.session, view.Revision}, seals[id]) != nil {
			return ErrMismatch
		}
	}
	return nil
}

func (d *RingDraft) Seal(entries []codex.Entry, seals map[string][]byte) (Submission, error) {
	return d.seal(entries, seals, nil)
}

func (d *RingDraft) seal(entries []codex.Entry, seals map[string][]byte, plan *RingPlan) (Submission, error) {
	v, err := d.Review(entries)
	if err != nil {
		return Submission{}, err
	}
	if err = d.checkSeals(v, seals); err != nil {
		return Submission{}, err
	}
	ordered := slices.Clone(entries)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Record.Writer < ordered[j].Record.Writer })
	proof, err := json.Marshal(ringEvidence{d.session, v.Revision, ordered, seals, plan})
	if err != nil || len(proof) > 8<<20 {
		return Submission{}, ErrMismatch
	}
	return Submission{Patch: v.Patch, Evidence: string(proof)}, nil
}

// ReplayRing uses a pinned plan and independently obtained review root.
// Replay proves convergence and authorship. Publication also needs a handoff.
func ReplayRing(p RingPlan, base, revision string, sub Submission) (Snapshot, error) {
	v, err := replayRingEvidence(&p, base, revision, sub.Evidence)
	if err != nil {
		return Snapshot{}, err
	}
	if v.Patch != sub.Patch {
		return Snapshot{}, ErrMismatch
	}
	return v, nil
}

// The workspace artifact embeds its plan. The original process trial
// supplies the plan separately. Both bind the plan to the pinned root.
func replayRingEvidence(p *RingPlan, base, revision, proof string) (Snapshot, error) {
	var ev ringEvidence
	if len(proof) > 8<<20 || json.Unmarshal([]byte(proof), &ev) != nil || revision == "" || ev.Revision != revision {
		return Snapshot{}, ErrMismatch
	}
	if p == nil {
		p = ev.Plan
	}
	if p == nil || len(ev.Entries) != len(p.Writers) || (ev.Plan != nil && nex.Hash(*ev.Plan) != nex.Hash(*p)) {
		return Snapshot{}, ErrMismatch
	}
	d, err := NewRingDraft(*p, base)
	if err != nil {
		return Snapshot{}, err
	}
	if ev.Session != d.session {
		return Snapshot{}, ErrMismatch
	}
	for i := 1; i < len(ev.Entries); i++ {
		if ev.Entries[i-1].Record.Writer >= ev.Entries[i].Record.Writer {
			return Snapshot{}, ErrMismatch
		}
	}
	raw, err := json.Marshal(ev)
	if err != nil || string(raw) != proof {
		return Snapshot{}, ErrMismatch
	}
	v, err := d.Review(ev.Entries)
	if err != nil {
		return Snapshot{}, err
	}
	if v.Revision != revision {
		return Snapshot{}, ErrMismatch
	}
	if err = d.checkSeals(v, ev.Seals); err != nil {
		return Snapshot{}, err
	}
	v.Sealed = true
	return v, nil
}
