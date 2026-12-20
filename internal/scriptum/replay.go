package scriptum

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/WillBeebe/nexum/v3/nex"
)

// Submission is the exact pair of artifact bodies for the integration task.
// Evidence contains the signed edits, never private keys or a copy of the base.
type Submission struct {
	Patch    string
	Evidence string
}

type evidence struct {
	Plan      plan                                `json:"plan"`
	Order     []string                            `json:"order,omitempty"`
	Rounds    []round                             `json:"rounds,omitempty"`
	Streams   map[string]*nex.StreamingWorkReport `json:"streams"`
	Revision  string                              `json:"revision"`
	GraphRoot string                              `json:"graph_root"`
	Spans     string                              `json:"spans_sha256"`
	Result    string                              `json:"result_sha256"`
	Patch     string                              `json:"patch_sha256"`
}

// Seal freezes exactly the previewed revision. A failed seal can be retried.
// The signer lookup is used only while sealing each contributing worker's stream.
func (r *Registry) Seal(revision string, signer func(string) (nex.Identity, error)) (Submission, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	d := r.d
	if revision != d.head || len(d.pending) != 0 {
		return Submission{}, ErrConflict
	}
	if r.sealed != nil {
		return *r.sealed, nil
	}
	if signer == nil {
		return Submission{}, errors.New("scriptum: signer lookup required")
	}
	preview := d.snapshot(false)
	if preview.Text == d.base {
		return Submission{}, errors.New("scriptum: no net change")
	}
	patch := preview.Patch
	ev := evidence{Plan: d.plan, Streams: make(map[string]*nex.StreamingWorkReport),
		Revision: d.head, GraphRoot: d.graph.Root(), Spans: nex.Hash(preview.Spans), Result: digest(preview.Text), Patch: digest(patch)}
	if d.plan.Replicated {
		ev.Rounds = r.rounds
	} else {
		for _, h := range d.history {
			ev.Order = append(ev.Order, h.author)
		}
	}
	for id, stream := range r.streams {
		key, err := signer(id)
		if err != nil {
			return Submission{}, err
		}
		candidate := stream.Clone()
		if _, err := candidate.SealSigned(key, d.head); err != nil {
			return Submission{}, err
		}
		ev.Streams[id] = candidate
	}
	raw, err := json.Marshal(ev)
	if err != nil {
		return Submission{}, err
	}
	proof := string(raw)
	replayed, err := Replay(d.base, revision, proof)
	if err != nil {
		return Submission{}, err
	}
	if replayed.Patch != patch || replayed.Text != preview.Text {
		return Submission{}, ErrMismatch
	}
	r.sealed = &Submission{Patch: patch, Evidence: proof}
	r.streams = nil
	return *r.sealed, nil
}

// Replay requires an independently pinned revision. It commits recursively to
// the initial plan and base, then each signed edit and synchronization round.
// Strict canonical encodings reject unknown, duplicate or substituted fields.
func Replay(base, revision, proof string) (Snapshot, error) {
	if len(proof) > 8<<20 || len(base) > maxFileBytes {
		return Snapshot{}, ErrMismatch
	}
	// Canonical workspace proofs on Codex start with the signed session ID.
	if strings.HasPrefix(proof, `{"Session":`) {
		return replayRingEvidence(nil, base, revision, proof)
	}
	var ev evidence
	if err := json.Unmarshal([]byte(proof), &ev); err != nil {
		return Snapshot{}, err
	}
	if ev.Revision != revision || revision == "" || len(ev.Order) > maxEdits || len(ev.Rounds) > maxEdits || len(ev.Streams) > maxWriters {
		return Snapshot{}, ErrMismatch
	}
	canonical, err := json.Marshal(ev)
	if err != nil || string(canonical) != proof {
		return Snapshot{}, ErrMismatch
	}
	d, err := ev.restore(base, true)
	if err != nil {
		return Snapshot{}, err
	}
	if d.head != revision || d.graph.Root() != ev.GraphRoot || len(d.pending) != 0 {
		return Snapshot{}, ErrMismatch
	}
	view := d.snapshot(true)
	if nex.Hash(view.Spans) != ev.Spans || digest(view.Text) != ev.Result || view.Text == base || digest(view.Patch) != ev.Patch {
		return Snapshot{}, ErrMismatch
	}
	return view, nil
}

// Live replication accepts signed checkpoints. Only offline verification of
// the final artifact also requires each contributing worker's signed seal.
func (ev *evidence) restore(base string, sealed bool) (*draft, error) {
	d, err := newDraft(ev.Plan, base)
	if err != nil {
		return nil, err
	}
	pins := make(map[string]nex.Public)
	for _, pub := range ev.Plan.Writers {
		pins[pub.ID()] = pub
	}
	total := 0
	for id, s := range ev.Streams {
		pub, ok := pins[id]
		if !ok || s == nil || s.WorkerID != id || s.TaskID != ev.Plan.TaskID || s.Generation != ev.Plan.Generation || s.FinalSummary != ev.Revision || s.Sealed != sealed {
			return nil, ErrMismatch
		}
		total += len(s.Checkpoints)
		if total > maxEdits {
			return nil, ErrMismatch
		}
		verify := nex.VerifyStreamingWorkReport
		if sealed {
			verify = nex.VerifyStreamingWorkReportStrict
		}
		if err := verify(pub, s); err != nil {
			return nil, fmt.Errorf("scriptum: verify stream: %w", err)
		}
	}
	if ev.Plan.Replicated {
		if len(ev.Order) != 0 || len(ev.Rounds) == 0 || len(ev.Plan.Writers) < minReplicaCount || len(ev.Plan.Writers) > maxReplicaCount {
			return nil, ErrMismatch
		}
		previous := make(round, len(ev.Plan.Writers))
		for _, counts := range ev.Rounds {
			if err := d.mergeRound(previous, counts, ev.Streams); err != nil {
				return nil, err
			}
			previous = counts
		}
		if len(d.history) != total {
			return nil, ErrMismatch
		}
		return d, nil
	}
	if total == 0 || total != len(ev.Order) || len(ev.Rounds) != 0 {
		return nil, ErrMismatch
	}
	used := make(map[string]int)
	for _, id := range ev.Order {
		s := ev.Streams[id]
		if s == nil || used[id] >= len(s.Checkpoints) {
			return nil, ErrMismatch
		}
		cp := s.Checkpoints[used[id]]
		used[id]++
		if _, err := d.replayCheckpoint(cp); err != nil {
			return nil, err
		}
	}
	return d, nil
}

func (d *draft) replayCheckpoint(cp nex.WorkCheckpoint) (Edit, error) {
	var op event
	if d.payload+len(cp.ChunkBytes) > maxPayload || json.Unmarshal(cp.ChunkBytes, &op) != nil || op.Head != d.head {
		return Edit{}, ErrMismatch
	}
	pos, err := d.locate(op.Edit)
	if err != nil {
		return Edit{}, err
	}
	// Rebuild the decision's meaning, including replaced spans and the
	// author's previous node. Graph.Merge checks the signature and DAG.
	op.Node.Record = d.record(cp.WorkerID, op.Edit, pos, op.Fari)
	want, err := json.Marshal(op)
	if err != nil || !bytes.Equal(want, cp.ChunkBytes) {
		return Edit{}, ErrMismatch
	}
	return op.Edit, d.commit(op, pos, cp)
}

// ReplaySubmission verifies the artifacts a witness actually received against
// this registry's sealed, independently pinned revision.
func (r *Registry) ReplaySubmission(sub Submission) (Snapshot, error) {
	r.mu.Lock()
	if r.sealed == nil || sub != *r.sealed {
		r.mu.Unlock()
		return Snapshot{}, ErrMismatch
	}
	base, head := r.d.base, r.d.head
	r.mu.Unlock()
	v, err := Replay(base, head, sub.Evidence)
	if err != nil {
		return Snapshot{}, err
	}
	if v.Patch != sub.Patch {
		return Snapshot{}, ErrMismatch
	}
	return v, nil
}

// Publication contains only the postimage from a verified handoff. Keeping
// replay separate from the rename lets the caller reacquire its path lease
// after verification, without holding the swarm lock across proof work.
type Publication struct {
	// All preparations from one registry share its one-shot landing guard.
	mu               *sync.Mutex
	landed           *bool
	path, base, text string
	generation       uint64
}

func (r *Registry) Prepare(revision string, sub Submission, h nex.TaskHandoffV3, resultHash string) (*Publication, error) {
	v, err := r.ReplaySubmission(sub)
	if err != nil {
		return nil, err
	}
	if revision != v.Revision {
		return nil, ErrMismatch
	}
	p := r.d.plan // immutable for the lifetime of the registry
	if err := verifyApproval(p, "", sub, h, resultHash); err != nil {
		return nil, err
	}
	return &Publication{mu: &r.mu, landed: &r.landed, path: p.Path, base: r.d.base, text: v.Text, generation: p.Generation}, nil
}

// A ring requires the witness pinned in its plan. A shared registry accepts
// an independent reviewer from the verified protocol.
func verifyApproval(p plan, witness string, sub Submission, h nex.TaskHandoffV3, resultHash string) error {
	res, _, err := nex.VerifyTaskHandoffV3(h, nex.TaskHandoffV3Pins{ExpectedTaskID: p.TaskID, ExpectedResultHash: resultHash})
	if err != nil {
		return fmt.Errorf("scriptum: verify handoff: %w", err)
	}
	if res.Outcome != nex.TaskAccepted || res.Lease.Generation != p.Generation ||
		len(p.Writers) == 0 || res.Lease.WorkerID != p.Writers[0].ID() || len(res.Artifacts) != 2 ||
		!slices.Contains(res.Artifacts, nex.TaskArtifact{Slot: "patch", Digest: digest(sub.Patch)}) ||
		!slices.Contains(res.Artifacts, nex.TaskArtifact{Slot: "scriptum", Digest: digest(sub.Evidence)}) {
		return ErrMismatch
	}
	participants := h.Spec.Participants
	stagePolicy := make(map[string]nex.GradedReviewPolicy, len(h.Spec.Stages))
	for _, stSpec := range h.Spec.Stages {
		pol := h.Spec.ReviewPolicy
		if stSpec.ReviewPolicy != nil {
			pol = *stSpec.ReviewPolicy
		}
		stagePolicy[stSpec.ID] = pol
	}
	reviewed := false
	for _, st := range h.Transcript.Stages {
		pol := stagePolicy[st.StageID]
		for _, rev := range st.Reviews {
			if rev.Approve && !rev.Severity.IsBlocking(pol) {
				// Public IDs also include encryption keys. A writer must not be
				// able to review under a second ID with the same signing key.
				i := slices.IndexFunc(participants, func(pub nex.Public) bool { return pub.ID() == rev.ReviewerID })
				if i < 0 || slices.ContainsFunc(p.Writers, func(pub nex.Public) bool {
					return bytes.Equal(pub.Signing, participants[i].Signing)
				}) {
					return errors.New("scriptum: a contributor cannot approve the patch")
				}
				if witness == "" || witness == rev.ReviewerID {
					reviewed = true
				}
			}
		}
	}
	if !reviewed {
		return errors.New("scriptum: independent approval required")
	}
	return nil
}

// Materialize publishes the verified bytes once without parsing a patch or
// doing a fuzzy context match. The caller must hold the checkout write lease.
func (p *Publication) Materialize(root string) error {
	if p == nil || p.mu == nil || p.landed == nil {
		return ErrMismatch
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if *p.landed {
		return errors.New("scriptum: already materialized")
	}
	if err := replaceBaseWithGeneration(root, p.path, p.base, p.text, p.generation); err != nil {
		return err
	}
	*p.landed = true
	return nil
}
