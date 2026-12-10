package comlinkbridge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"sort"
	"strings"

	"github.com/WillBeebe/nectere/internal/swarm"
)

const (
	// EnvComlinkWorkspacePrefixes optionally restricts inbound and outbound workspace
	// mesh projections to a comma-separated list of repository-relative directory prefixes.
	EnvComlinkWorkspacePrefixes   = "NECTERE_COMLINK_WORKSPACE_PREFIXES"
	defaultMaxPrefixesPerRootTree = 4
)

func normalizeWorkspacePrefix(raw string) string {
	s := strings.TrimSpace(strings.ReplaceAll(raw, "\\", "/"))
	s = strings.TrimPrefix(s, "./")
	s = strings.Trim(s, "/")
	if s == "" || s == "." {
		return ""
	}
	cleaned := path.Clean(s)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return ""
	}
	return cleaned
}

// ParseWorkspacePrefixes parses a comma-separated list of repo-relative directory prefixes.
func ParseWorkspacePrefixes(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	seen := make(map[string]struct{})
	var out []string
	for _, part := range strings.Split(raw, ",") {
		norm := normalizeWorkspacePrefix(part)
		if norm == "" {
			continue
		}
		if _, dup := seen[norm]; dup {
			continue
		}
		seen[norm] = struct{}{}
		out = append(out, norm)
	}
	sort.Strings(out)
	return out
}

// WorkspacePrefixesFromEnv reads NECTERE_COMLINK_WORKSPACE_PREFIXES.
func WorkspacePrefixesFromEnv() []string {
	return ParseWorkspacePrefixes(os.Getenv(EnvComlinkWorkspacePrefixes))
}

func pathMatchesAnyPrefix(p string, prefixes []string) bool {
	norm := normalizeWorkspacePrefix(p)
	if norm == "" {
		return false
	}
	for _, pref := range prefixes {
		if norm == pref || strings.HasPrefix(norm, pref+"/") || strings.HasPrefix(pref, norm+"/") {
			return true
		}
	}
	return false
}

func filterPathsByPrefixes(paths, prefixes []string) []string {
	if len(paths) == 0 {
		return nil
	}
	var out []string
	for _, p := range paths {
		if pathMatchesAnyPrefix(p, prefixes) {
			out = append(out, p)
		}
	}
	return out
}

// FilterWorkspaceAnnounceByPrefixes restricts ann's sessions and path leases to entries
// overlapping at least one prefix in prefixes. Empty prefixes returns a copy unchanged.
func FilterWorkspaceAnnounceByPrefixes(ann swarm.RemoteWorkspaceAnnounce, prefixes []string) swarm.RemoteWorkspaceAnnounce {
	work := cloneWorkspaceAnnounce(ann)
	normPrefixes := make([]string, 0, len(prefixes))
	for _, p := range prefixes {
		if n := normalizeWorkspacePrefix(p); n != "" {
			normPrefixes = append(normPrefixes, n)
		}
	}
	if len(normPrefixes) == 0 {
		return work
	}
	kept := make([]swarm.RemoteWorkspaceSession, 0, len(work.Sessions))
	for _, s := range work.Sessions {
		s.WritePaths = filterPathsByPrefixes(s.WritePaths, normPrefixes)
		s.ReadPaths = filterPathsByPrefixes(s.ReadPaths, normPrefixes)
		s.SoftPaths = filterPathsByPrefixes(s.SoftPaths, normPrefixes)
		if len(s.WritePaths) == 0 && len(s.ReadPaths) == 0 && len(s.SoftPaths) == 0 {
			continue
		}
		kept = append(kept, s)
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
		n := normalizeWorkspacePrefix(raw)
		if n == "" {
			continue
		}
		if _, dup := seen[n]; dup {
			continue
		}
		seen[n] = struct{}{}
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

func collapsePathsToPrefixes(paths []string, maxPrefixes int) []string {
	cur := dedupeSortedPaths(paths)
	if maxPrefixes <= 0 || len(cur) <= maxPrefixes {
		return cur
	}
	// Progressively fold deepest directory segments upward until within budget.
	for len(cur) > maxPrefixes {
		maxDepth := 0
		for _, p := range cur {
			if d := strings.Count(p, "/"); d > maxDepth {
				maxDepth = d
			}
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
	if len(cur) > maxPrefixes {
		cur = cur[:maxPrefixes]
	}
	return cur
}

// SummarizeWorkspaceAnnounce folds descendant child swarms under their RootSwarmID
// and collapses fine-grained path lists to compact directory prefixes per root tree.
func SummarizeWorkspaceAnnounce(ann swarm.RemoteWorkspaceAnnounce, maxPrefixesPerRoot int) swarm.RemoteWorkspaceAnnounce {
	if maxPrefixesPerRoot <= 0 {
		maxPrefixesPerRoot = defaultMaxPrefixesPerRootTree
	}
	out := cloneWorkspaceAnnounce(ann)
	if len(out.Sessions) == 0 {
		return out
	}
	type rootGroup struct {
		rep      swarm.RemoteWorkspaceSession
		hasRoot  bool
		children int
		writes   []string
		reads    []string
		softs    []string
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
			rep.SessionID = rootID
			rep.RootSwarmID = rootID
			g = &rootGroup{rep: rep, hasRoot: isRoot}
			if !isRoot {
				g.children = 1
			}
			groups[key] = g
		} else {
			if isRoot && !g.hasRoot {
				rep := s
				rep.RootSwarmID = rootID
				if g.rep.LeaseSeq > rep.LeaseSeq {
					rep.LeaseSeq = g.rep.LeaseSeq
				}
				if g.rep.UpdatedAt.After(rep.UpdatedAt) {
					rep.UpdatedAt = g.rep.UpdatedAt
				}
				if g.rep.ExpiresAt.After(rep.ExpiresAt) {
					rep.ExpiresAt = g.rep.ExpiresAt
				}
				g.rep = rep
				g.hasRoot = true
			} else {
				g.children++
				if s.LeaseSeq > g.rep.LeaseSeq {
					g.rep.LeaseSeq = s.LeaseSeq
				}
				if s.UpdatedAt.After(g.rep.UpdatedAt) {
					g.rep.UpdatedAt = s.UpdatedAt
				}
				if s.ExpiresAt.After(g.rep.ExpiresAt) {
					g.rep.ExpiresAt = s.ExpiresAt
				}
			}
		}
		g.writes = append(g.writes, s.WritePaths...)
		g.reads = append(g.reads, s.ReadPaths...)
		g.softs = append(g.softs, s.SoftPaths...)
	}

	keys := make([]string, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	collapsed := make([]swarm.RemoteWorkspaceSession, 0, len(keys))
	for _, k := range keys {
		g := groups[k]
		rep := g.rep
		rep.WritePaths = collapsePathsToPrefixes(g.writes, maxPrefixesPerRoot)
		rep.ReadPaths = collapsePathsToPrefixes(g.reads, maxPrefixesPerRoot)
		rep.SoftPaths = collapsePathsToPrefixes(g.softs, maxPrefixesPerRoot)
		if g.children > 0 {
			suffix := fmt.Sprintf(" (+%d children)", g.children)
			if !strings.Contains(rep.Title, " children)") {
				rep.Title = strings.TrimSpace(truncateStringBytes(rep.Title, 64)) + suffix
			}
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

// ComputeWorkspaceDigest returns a deterministic map of repo_fingerprint -> SHA-256 hex
// over the announce's canonical session and path-lease state (ignoring volatile timestamps).
func ComputeWorkspaceDigest(ann swarm.RemoteWorkspaceAnnounce) map[string]string {
	fp := strings.TrimSpace(ann.RepoFingerprint)
	if fp == "" {
		return nil
	}
	items := make([]canonicalWorkspaceDigestSession, 0, len(ann.Sessions))
	for _, s := range ann.Sessions {
		items = append(items, canonicalWorkspaceDigestSession{
			PeerNumber:  s.PeerNumber,
			SessionID:   s.SessionID,
			RootSwarmID: s.RootSwarmID,
			WritePaths:  dedupeSortedPaths(s.WritePaths),
			ReadPaths:   dedupeSortedPaths(s.ReadPaths),
			SoftPaths:   dedupeSortedPaths(s.SoftPaths),
			LeaseSeq:    s.LeaseSeq,
		})
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].PeerNumber != items[j].PeerNumber {
			return items[i].PeerNumber < items[j].PeerNumber
		}
		return items[i].SessionID < items[j].SessionID
	})
	raw, _ := json.Marshal(items)
	sum := sha256.Sum256(raw)
	return map[string]string{fp: hex.EncodeToString(sum[:])}
}

func digestMapsEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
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
	digests := ComputeWorkspaceDigest(ann)
	if f.lastSentWSDigest == nil {
		f.lastSentWSDigest = make(map[string]map[string]string)
	}
	if f.lastSentWSDigest[peerNum] == nil {
		f.lastSentWSDigest[peerNum] = make(map[string]string)
	}
	f.lastSentWSDigest[peerNum][fp] = digests[fp]
}

// SendWorkspaceDigestIfChanged transmits a full (prefix-summarized when large)
// workspace_announce when the peer's last recorded repo digest differs, or a compact
// ~200 B workspace_digest heartbeat when unchanged.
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
	client := f.client
	callID := c.callID
	hostLabel := f.hostLabel
	explicitHost := f.explicitHostLabel
	prev := ""
	if m := f.lastSentWSDigest[peerNum]; m != nil {
		prev = m[fp]
	}
	f.mu.Unlock()

	prepared = applyHostLabelToAnnounce(prepared, hostLabel, explicitHost)
	if fp != "" && prev != "" && prev == digests[fp] {
		msg := remoteOpMessage{
			NectereOp:        OpWorkspaceDigest,
			ProtoVersion:     ComlinkProtoV2,
			MsgID:            newMsgID(),
			WorkspaceDigests: digests,
		}
		raw, mErr := json.Marshal(msg)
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
