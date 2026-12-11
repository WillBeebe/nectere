package comlinkbridge

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
)

const (
	EnvComlinkWorkspacePrefixes   = "NECTERE_COMLINK_WORKSPACE_PREFIXES"
	defaultMaxPrefixesPerRootTree = 4
)

func normalizeWorkspacePrefix(raw string) string {
	s := strings.Trim(strings.TrimPrefix(strings.TrimSpace(strings.ReplaceAll(raw, "\\", "/")), "./"), "/")
	if s == "" || s == "." {
		return ""
	}
	cleaned := path.Clean(s)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return ""
	}
	return cleaned
}

func ParseWorkspacePrefixes(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	return dedupeSortedPaths(strings.Split(raw, ","))
}

func WorkspacePrefixesFromEnv() []string {
	return ParseWorkspacePrefixes(os.Getenv(EnvComlinkWorkspacePrefixes))
}

func pathMatchesAnyPrefix(p string, prefixes []string) bool {
	norm := normalizeWorkspacePrefix(p)
	return norm != "" && slices.ContainsFunc(prefixes, func(pref string) bool {
		return norm == pref || strings.HasPrefix(norm, pref+"/") || strings.HasPrefix(pref, norm+"/")
	})
}

func filterPathsByPrefixes(paths, prefixes []string) []string {
	var out []string
	for _, p := range paths {
		if pathMatchesAnyPrefix(p, prefixes) {
			out = append(out, p)
		}
	}
	return out
}

func FilterWorkspaceAnnounceByPrefixes(ann swarm.RemoteWorkspaceAnnounce, prefixes []string) swarm.RemoteWorkspaceAnnounce {
	work := cloneWorkspaceAnnounce(ann)
	normPrefixes := dedupeSortedPaths(prefixes)
	if len(normPrefixes) == 0 {
		return work
	}
	kept := work.Sessions[:0]
	for _, s := range work.Sessions {
		for dst, src := range map[*[]string][]string{&s.WritePaths: s.WritePaths, &s.ReadPaths: s.ReadPaths, &s.SoftPaths: s.SoftPaths} {
			*dst = filterPathsByPrefixes(src, normPrefixes)
		}
		if len(s.WritePaths) > 0 || len(s.ReadPaths) > 0 || len(s.SoftPaths) > 0 {
			kept = append(kept, s)
		}
	}
	work.Sessions = kept
	return work
}

func dedupeSortedPaths(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, raw := range in {
		if n := normalizeWorkspacePrefix(raw); n != "" {
			if _, dup := seen[n]; !dup {
				seen[n] = struct{}{}
				out = append(out, n)
			}
		}
	}
	slices.Sort(out)
	return out
}

func collapsePathsToPrefixes(paths []string, maxPrefixes int) []string {
	cur := dedupeSortedPaths(paths)
	for maxPrefixes > 0 && len(cur) > maxPrefixes {
		maxDepth := 0
		for _, p := range cur {
			maxDepth = max(maxDepth, strings.Count(p, "/"))
		}
		if maxDepth == 0 {
			break
		}
		next := make([]string, 0, len(cur))
		for _, p := range cur {
			if strings.Count(p, "/") == maxDepth {
				if idx := strings.LastIndexByte(p, '/'); idx > 0 {
					p = p[:idx]
				}
			}
			next = append(next, p)
		}
		cur = dedupeSortedPaths(next)
	}
	if maxPrefixes > 0 && len(cur) > maxPrefixes {
		return cur[:maxPrefixes]
	}
	return cur
}

func maxTime(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

func SummarizeWorkspaceAnnounce(ann swarm.RemoteWorkspaceAnnounce, maxPrefixesPerRoot int) swarm.RemoteWorkspaceAnnounce {
	if maxPrefixesPerRoot <= 0 {
		maxPrefixesPerRoot = defaultMaxPrefixesPerRootTree
	}
	out := cloneWorkspaceAnnounce(ann)
	if len(out.Sessions) == 0 {
		return out
	}
	type rootGroup struct {
		rep                  swarm.RemoteWorkspaceSession
		hasRoot              bool
		children             int
		writes, reads, softs []string
	}
	groups := make(map[string]*rootGroup)
	for _, s := range out.Sessions {
		rootID := strings.TrimSpace(s.RootSwarmID)
		if rootID == "" {
			rootID = s.SessionID
		}
		key := s.PeerNumber + "\x00" + rootID
		g, ok := groups[key]
		isRoot := s.SessionID == rootID
		if !ok {
			rep := s
			rep.SessionID, rep.RootSwarmID = rootID, rootID
			g = &rootGroup{rep: rep, hasRoot: isRoot}
			if !isRoot {
				g.children = 1
			}
			groups[key] = g
		} else {
			base := g.rep
			if isRoot && !g.hasRoot {
				g.rep, g.rep.RootSwarmID, g.hasRoot = s, rootID, true
			} else {
				g.children++
				base = s
			}
			g.rep.LeaseSeq = max(g.rep.LeaseSeq, base.LeaseSeq)
			g.rep.UpdatedAt = maxTime(g.rep.UpdatedAt, base.UpdatedAt)
			g.rep.ExpiresAt = maxTime(g.rep.ExpiresAt, base.ExpiresAt)
		}
		g.writes = append(g.writes, s.WritePaths...)
		g.reads = append(g.reads, s.ReadPaths...)
		g.softs = append(g.softs, s.SoftPaths...)
	}

	collapsed := make([]swarm.RemoteWorkspaceSession, 0, len(groups))
	for _, k := range slices.Sorted(maps.Keys(groups)) {
		g := groups[k]
		rep := g.rep
		for dst, src := range map[*[]string][]string{&rep.WritePaths: g.writes, &rep.ReadPaths: g.reads, &rep.SoftPaths: g.softs} {
			*dst = collapsePathsToPrefixes(src, maxPrefixesPerRoot)
		}
		if g.children > 0 && !strings.Contains(rep.Title, " children)") {
			rep.Title = strings.TrimSpace(truncateStringBytes(rep.Title, 64)) + fmt.Sprintf(" (+%d children)", g.children)
		}
		collapsed = append(collapsed, rep)
	}
	out.Sessions = collapsed
	return out
}

type canonicalWorkspaceDigestSession struct {
	PeerNumber  string   `json:"p,omitempty"`
	SessionID   string   `json:"s"`
	RootSwarmID string   `json:"r,omitempty"`
	WritePaths  []string `json:"w,omitempty"`
	ReadPaths   []string `json:"rd,omitempty"`
	SoftPaths   []string `json:"sf,omitempty"`
	LeaseSeq    uint64   `json:"q,omitempty"`
}

func ComputeWorkspaceDigest(ann swarm.RemoteWorkspaceAnnounce) map[string]string {
	fp := strings.TrimSpace(ann.RepoFingerprint)
	if fp == "" {
		return nil
	}
	items := make([]canonicalWorkspaceDigestSession, len(ann.Sessions))
	for i, s := range ann.Sessions {
		items[i] = canonicalWorkspaceDigestSession{
			PeerNumber: s.PeerNumber, SessionID: s.SessionID, RootSwarmID: s.RootSwarmID,
			WritePaths: dedupeSortedPaths(s.WritePaths), ReadPaths: dedupeSortedPaths(s.ReadPaths), SoftPaths: dedupeSortedPaths(s.SoftPaths), LeaseSeq: s.LeaseSeq,
		}
	}
	slices.SortFunc(items, func(a, b canonicalWorkspaceDigestSession) int {
		if c := cmp.Compare(a.PeerNumber, b.PeerNumber); c != 0 {
			return c
		}
		return cmp.Compare(a.SessionID, b.SessionID)
	})
	raw, _ := json.Marshal(items)
	sum := sha256.Sum256(raw)
	return map[string]string{fp: hex.EncodeToString(sum[:])}
}

func (f *FederationBridge) recordSentWorkspaceAnnounceLocked(peerNum string, ann swarm.RemoteWorkspaceAnnounce) {
	fp := strings.TrimSpace(ann.RepoFingerprint)
	if fp == "" {
		return
	}
	if f.localWSAnnounces == nil {
		f.localWSAnnounces = make(map[string]swarm.RemoteWorkspaceAnnounce)
	}
	f.localWSAnnounces[fp] = cloneWorkspaceAnnounce(ann)
	if f.lastSentWSDigest == nil {
		f.lastSentWSDigest = make(map[string]map[string]string)
	}
	if f.lastSentWSDigest[peerNum] == nil {
		f.lastSentWSDigest[peerNum] = make(map[string]string)
	}
	f.lastSentWSDigest[peerNum][fp] = ComputeWorkspaceDigest(ann)[fp]
}

func (f *FederationBridge) SendWorkspaceDigestIfChanged(ctx context.Context, peerNum string, announce swarm.RemoteWorkspaceAnnounce) (sentAnnounce bool, sentDigest bool, err error) {
	if f == nil {
		return false, false, nil
	}
	prepared := FilterWorkspaceAnnounceByPrefixes(announce, WorkspacePrefixesFromEnv())
	if len(prepared.Sessions) > 16 {
		prepared = SummarizeWorkspaceAnnounce(prepared, defaultMaxPrefixesPerRootTree)
	}
	digests := ComputeWorkspaceDigest(prepared)
	fp := strings.TrimSpace(prepared.RepoFingerprint)

	f.mu.Lock()
	if !f.isWorkspacePeerLocked(peerNum) {
		f.mu.Unlock()
		return false, false, fmt.Errorf("%w: peer %.16s", ErrWorkspacePeerNotAllowed, peerNum)
	}
	c := f.circuits[peerNum]
	if f.closed || f.client == nil || c == nil || c.state != CircuitOnline || c.protoVersion != ComlinkProtoV2 || !c.helloVerified || c.callID == "" {
		f.mu.Unlock()
		return false, false, nil
	}
	client, callID, hostLabel, explicitHost, prev := f.client, c.callID, f.hostLabel, f.explicitHostLabel, f.lastSentWSDigest[peerNum][fp]
	f.mu.Unlock()

	prepared = applyHostLabelToAnnounce(prepared, hostLabel, explicitHost)
	if fp != "" && prev != "" && prev == digests[fp] {
		raw, mErr := json.Marshal(remoteOpMessage{NectereOp: OpWorkspaceDigest, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(), WorkspaceDigests: digests})
		if mErr != nil {
			return false, false, mErr
		}
		if sErr := f.sendWorkspaceOrderedFrame(ctx, client, callID, string(raw)); sErr != nil {
			return false, false, sErr
		}
		return false, true, nil
	}
	if sErr := f.SendWorkspaceAnnounceToPeer(ctx, peerNum, prepared); sErr != nil {
		return false, false, sErr
	}
	return true, false, nil
}
