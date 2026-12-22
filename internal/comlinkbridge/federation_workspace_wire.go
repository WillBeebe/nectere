package comlinkbridge

import (
	"encoding/json"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type signedWorkspaceEventPayload struct {
	OriginMsgID     string                      `json:"origin_msg_id"`
	OriginPubID     string                      `json:"origin_pub_id"`
	RepoFingerprint string                      `json:"repo_fingerprint"`
	Kind            string                      `json:"kind"`
	Intent          string                      `json:"intent,omitempty"`
	Title           string                      `json:"title,omitempty"`
	Status          string                      `json:"status,omitempty"`
	SupersedesID    string                      `json:"supersedes_id,omitempty"`
	ID              string                      `json:"id,omitempty"`
	FromSession     string                      `json:"from_session"`
	FromLabel       string                      `json:"from_label,omitempty"`
	ToSession       string                      `json:"to_session,omitempty"`
	ToMember        string                      `json:"to_member,omitempty"`
	ThreadID        string                      `json:"thread_id,omitempty"`
	TTLHops         int                         `json:"ttl_hops,omitempty"`
	Wake            *bool                       `json:"wake,omitempty"` // nil means the sender did not declare wake intent.
	Silent          bool                        `json:"silent,omitempty"`
	Paths           []string                    `json:"paths,omitempty"`
	Body            string                      `json:"body"`
	Branch          string                      `json:"branch,omitempty"`
	CommitSHA       string                      `json:"commit_sha,omitempty"`
	ArtifactRef     *swarm.WorkspaceArtifactRef `json:"artifact_ref,omitempty"`
	TimestampUTC    string                      `json:"timestamp_utc,omitempty"`
}

func canonicalWorkspaceEventPayload(ev swarm.WorkspaceEvent) signedWorkspaceEventPayload {
	var paths []string
	if len(ev.Paths) > 0 {
		paths = append([]string(nil), ev.Paths...)
	}
	ts := ""
	if !ev.Timestamp.IsZero() {
		ts = ev.Timestamp.UTC().Format(time.RFC3339Nano)
	}
	var artRef *swarm.WorkspaceArtifactRef
	if ev.ArtifactRef != nil {
		cp := *ev.ArtifactRef
		artRef = &cp
	}
	return signedWorkspaceEventPayload{
		OriginMsgID:     ev.OriginMsgID,
		OriginPubID:     ev.OriginPubID,
		RepoFingerprint: ev.RepoFingerprint,
		Kind:            ev.Kind,
		Intent:          ev.Intent,
		Title:           ev.Title,
		Status:          ev.Status,
		SupersedesID:    ev.SupersedesID,
		ID:              ev.ID,
		FromSession:     ev.FromSession,
		FromLabel:       ev.FromLabel,
		ToSession:       ev.ToSession,
		ToMember:        ev.ToMember,
		ThreadID:        ev.ThreadID,
		TTLHops:         ev.TTLHops,
		Wake:            ev.Wake,
		Silent:          ev.Silent,
		Paths:           paths,
		Body:            ev.Body,
		Branch:          ev.Branch,
		CommitSHA:       ev.CommitSHA,
		ArtifactRef:     artRef,
		TimestampUTC:    ts,
	}
}

type cachedWorkspacePrefixesEntry struct {
	raw      string
	prefixes []string
}

var workspacePrefixesCache atomic.Pointer[cachedWorkspacePrefixesEntry]

func refreshWorkspacePrefixesCache() []string {
	raw := os.Getenv(EnvComlinkWorkspacePrefixes)
	if cur := workspacePrefixesCache.Load(); cur != nil && cur.raw == raw {
		return cur.prefixes
	}
	parsed := ParseWorkspacePrefixes(raw)
	workspacePrefixesCache.Store(&cachedWorkspacePrefixesEntry{raw: raw, prefixes: parsed})
	return parsed
}

func cachedWorkspacePrefixes() []string {
	if cur := workspacePrefixesCache.Load(); cur != nil {
		return cur.prefixes
	}
	return refreshWorkspacePrefixesCache()
}

func cloneWorkspaceAnnounce(ann swarm.RemoteWorkspaceAnnounce) swarm.RemoteWorkspaceAnnounce {
	cp := ann
	if len(ann.Sessions) > 0 {
		cp.Sessions = make([]swarm.RemoteWorkspaceSession, len(ann.Sessions))
		for i, s := range ann.Sessions {
			sc := s
			if len(s.WritePaths) > 0 {
				sc.WritePaths = append([]string(nil), s.WritePaths...)
			}
			if len(s.ReadPaths) > 0 {
				sc.ReadPaths = append([]string(nil), s.ReadPaths...)
			}
			if len(s.SoftPaths) > 0 {
				sc.SoftPaths = append([]string(nil), s.SoftPaths...)
			}
			cp.Sessions[i] = sc
		}
	}
	return cp
}

func applyHostLabelToAnnounce(ann swarm.RemoteWorkspaceAnnounce, hostLabel string, explicit bool) swarm.RemoteWorkspaceAnnounce {
	if hostLabel == "" {
		return ann
	}
	cp := cloneWorkspaceAnnounce(ann)
	if explicit || strings.TrimSpace(cp.HostLabel) == "" {
		cp.HostLabel = hostLabel
	}
	for i := range cp.Sessions {
		if explicit || strings.TrimSpace(cp.Sessions[i].HostLabel) == "" {
			cp.Sessions[i].HostLabel = hostLabel
		}
	}
	return cp
}

func truncateStringBytes(s string, maxLen int) string {
	if maxLen <= 0 || len(s) <= maxLen {
		return s
	}
	return s[:maxLen]
}

// fitWorkspaceAnnounceFrame marshals announce into a workspace_announce frame guaranteed
// to stay <= maxFrameBytes (trimming path lists and setting Truncated=true rather than
// failing with ErrFrameTooLarge).
func fitWorkspaceAnnounceFrame(ann swarm.RemoteWorkspaceAnnounce, maxFrameBytes int) ([]byte, error) {
	if maxFrameBytes <= 0 || maxFrameBytes > MaxEventTextBytes {
		maxFrameBytes = FrameChunkTriggerBytes
	}
	work := cloneWorkspaceAnnounce(ann)
	marshalFrame := func(a swarm.RemoteWorkspaceAnnounce) ([]byte, error) {
		annRaw, err := json.Marshal(a)
		if err != nil {
			return nil, err
		}
		return json.Marshal(remoteOpMessage{
			NectereOp:            OpWorkspaceAnnounce,
			ProtoVersion:         ComlinkProtoV2,
			MsgID:                newMsgID(),
			WorkspaceAnnounceRaw: annRaw,
		})
	}

	raw, err := marshalFrame(work)
	if err != nil {
		return nil, err
	}
	if len(raw) <= maxFrameBytes {
		return raw, nil
	}

	// Fold descendant child swarms under RootSwarmID and collapse paths to directory prefixes
	// before falling back to lossy path slicing or dropping sessions.
	for _, prefCap := range []int{4, 2, 1} {
		summarized := SummarizeWorkspaceAnnounce(work, prefCap)
		summarized.Truncated = true
		if sRaw, sErr := marshalFrame(summarized); sErr == nil && len(sRaw) <= maxFrameBytes {
			return sRaw, nil
		}
		work = summarized
	}

	// Progressively trim per-session path slices & metadata until the frame fits.
	work.Truncated = true
	for _, pathCap := range []int{128, 64, 32, 16, 8, 4, 2, 1, 0} {
		for i := range work.Sessions {
			s := &work.Sessions[i]
			if len(s.WritePaths) > pathCap {
				s.WritePaths = s.WritePaths[:pathCap]
			}
			if len(s.ReadPaths) > pathCap {
				s.ReadPaths = s.ReadPaths[:pathCap]
			}
			if len(s.SoftPaths) > pathCap {
				s.SoftPaths = s.SoftPaths[:pathCap]
			}
			if pathCap <= 8 {
				s.Goal = truncateStringBytes(s.Goal, 80)
				s.Title = truncateStringBytes(s.Title, 64)
			}
		}
		raw, err = marshalFrame(work)
		if err != nil {
			return nil, err
		}
		if len(raw) <= maxFrameBytes {
			return raw, nil
		}
	}

	// If still oversized due to high session count, halve Sessions until it fits.
	for len(work.Sessions) > 0 {
		work.Sessions = work.Sessions[:len(work.Sessions)/2]
		raw, err = marshalFrame(work)
		if err != nil {
			return nil, err
		}
		if len(raw) <= maxFrameBytes {
			return raw, nil
		}
	}
	return raw, nil
}

func fitWorkspaceLeaseDeltaFrame(delta swarm.RemoteWorkspaceLeaseDelta, maxFrameBytes int) ([]byte, error) {
	if maxFrameBytes <= 0 || maxFrameBytes > MaxEventTextBytes {
		maxFrameBytes = FrameChunkTriggerBytes
	}
	work := delta
	if len(delta.WritePaths) > 0 {
		work.WritePaths = append([]string(nil), delta.WritePaths...)
	}
	if len(delta.ReadPaths) > 0 {
		work.ReadPaths = append([]string(nil), delta.ReadPaths...)
	}
	if len(delta.SoftPaths) > 0 {
		work.SoftPaths = append([]string(nil), delta.SoftPaths...)
	}
	marshalFrame := func(d swarm.RemoteWorkspaceLeaseDelta) ([]byte, error) {
		deltaRaw, err := json.Marshal(d)
		if err != nil {
			return nil, err
		}
		return json.Marshal(remoteOpMessage{
			NectereOp:              OpWorkspaceLeaseDelta,
			ProtoVersion:           ComlinkProtoV2,
			MsgID:                  newMsgID(),
			WorkspaceLeaseDeltaRaw: deltaRaw,
		})
	}
	raw, err := marshalFrame(work)
	if err != nil {
		return nil, err
	}
	if len(raw) <= maxFrameBytes {
		return raw, nil
	}
	for _, pathCap := range []int{128, 64, 32, 16, 8, 4, 2, 1, 0} {
		if len(work.WritePaths) > pathCap {
			work.WritePaths = work.WritePaths[:pathCap]
		}
		if len(work.ReadPaths) > pathCap {
			work.ReadPaths = work.ReadPaths[:pathCap]
		}
		if len(work.SoftPaths) > pathCap {
			work.SoftPaths = work.SoftPaths[:pathCap]
		}
		if pathCap <= 8 {
			work.Goal = truncateStringBytes(work.Goal, 80)
			work.Title = truncateStringBytes(work.Title, 64)
		}
		raw, err = marshalFrame(work)
		if err != nil {
			return nil, err
		}
		if len(raw) <= maxFrameBytes {
			return raw, nil
		}
	}
	return raw, nil
}

type workspaceTarget struct {
	peerNum string
	callID  string
}
