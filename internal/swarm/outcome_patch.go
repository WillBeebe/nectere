package swarm

import (
	"bytes"
	"errors"
	"slices"
	"unicode/utf8"

	"github.com/WillBeebe/nexum/v3/nex"
)

// Submitted artifacts only. Never inspect a live checkout or infer worker
// authorship from owned_paths. Bound both the verified bytes and each response.
const MaxOutcomePatchBytes = 8 << 20
const outcomePatchPageBytes = 16 << 10

var (
	ErrOutcomePatchText   = errors.New("patch must contain plain UTF-8 text")
	ErrOutcomePatchOffset = errors.New("invalid patch byte offset")
	errOutcomePatchStale  = errors.New("no matching signed patch")
)

type OutcomePatchPage struct {
	Task       string  `json:"task"`
	Generation uint64  `json:"generation"`
	ReportRef  string  `json:"report_ref"`
	Ref        string  `json:"ref"`
	Offset     uint64  `json:"offset"`
	TotalBytes uint64  `json:"total_bytes"`
	Content    string  `json:"content"`
	NextOffset *uint64 `json:"next_offset"`
}

func (m *Manager) outcomePatchRef(swarmID, task string, gen uint64, report, digest string) (nex.ArtifactRef, string) {
	s, ok := m.GetSwarmReadOnly(swarmID)
	if !ok || s == nil || s.SwarmID != swarmID {
		return nex.ArtifactRef{}, ""
	}
	t := s.Tasks[task]
	if t == nil || t.Generation != gen || t.ReportHash != report || t.Result == nil {
		return nex.ArtifactRef{}, ""
	}
	o := outcomeProof(s, BuildOutcome(s, ComputeEffectiveTaskStats(s)), true)
	if o.Subject == nil || o.Subject.Task != task || !slices.Contains(o.Actions, "inspect_changes") {
		return nex.ArtifactRef{}, ""
	}
	for _, slot := range []string{"patch", "diff"} {
		ref, ok := t.Artifacts[slot]
		if ok && ref.Digest == digest && ref.Size > 0 && ref.Size <= MaxOutcomePatchBytes && ref.Validate() == nil &&
			slices.Contains(t.Result.Artifacts, nex.TaskArtifact{Slot: slot, Digest: digest}) {
			return ref, t.ResultHash
		}
	}
	return nex.ArtifactRef{}, ""
}

func (m *Manager) OutcomePatch(swarmID, task string, gen uint64, report, digest string, offset uint64) (OutcomePatchPage, error) {
	ref, head := m.outcomePatchRef(swarmID, task, gen, report, digest)
	if head == "" {
		return OutcomePatchPage{}, errOutcomePatchStale
	}
	if offset >= ref.Size {
		return OutcomePatchPage{}, ErrOutcomePatchOffset
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return OutcomePatchPage{}, errOutcomePatchStale
	}
	arts, err := m.ensureArtifacts(ls)
	if err != nil {
		return OutcomePatchPage{}, errOutcomePatchStale
	}
	raw, err := arts.GetVerified(ref)
	if err != nil || uint64(len(raw)) != ref.Size {
		return OutcomePatchPage{}, errOutcomePatchStale
	}
	if !utf8.Valid(raw) || bytes.IndexByte(raw, 0) >= 0 {
		return OutcomePatchPage{}, ErrOutcomePatchText
	}
	if !utf8.RuneStart(raw[offset]) {
		return OutcomePatchPage{}, ErrOutcomePatchOffset
	}
	end := min(offset+outcomePatchPageBytes, ref.Size)
	for end < ref.Size && !utf8.RuneStart(raw[end]) {
		end--
	}
	page := OutcomePatchPage{Task: task, Generation: gen, ReportRef: report, Ref: digest, Offset: offset, TotalBytes: ref.Size, Content: string(raw[offset:end])}
	if end < ref.Size {
		page.NextOffset = &end
	}
	if current, result := m.outcomePatchRef(swarmID, task, gen, report, digest); result != head || current != ref {
		return OutcomePatchPage{}, errOutcomePatchStale
	}
	return page, nil
}
