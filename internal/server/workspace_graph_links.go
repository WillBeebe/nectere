package server

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type workspacePeerResolver struct {
	knownPeers map[string]bool
	aliases    map[string]string
	allIDs     []string
}

func newWorkspacePeerResolver(swarms []WorkspaceGraphSwarm, solos []WorkspaceGraphSolo, remotes []WorkspaceGraphRemote) workspacePeerResolver {
	r := workspacePeerResolver{
		knownPeers: make(map[string]bool, len(swarms)+len(solos)+len(remotes)),
		aliases:    make(map[string]string),
	}
	addPeer := func(canonical string, extraAliases ...string) {
		if canonical == "" {
			return
		}
		if !r.knownPeers[canonical] {
			r.knownPeers[canonical] = true
			r.allIDs = append(r.allIDs, canonical)
		}
		r.aliases[canonical] = canonical
		for _, al := range extraAliases {
			if al = strings.TrimSpace(al); al != "" {
				if _, exists := r.aliases[al]; !exists {
					r.aliases[al] = canonical
				}
			}
		}
	}
	for _, sw := range swarms {
		addPeer(sw.SwarmID)
	}
	for _, so := range solos {
		addPeer(so.SessionID, so.ConvID)
	}
	for _, rem := range remotes {
		canonical := cmp.Or(rem.FullSessionID, rem.SessionID)
		var extra []string
		if rem.SessionID != "" && rem.SessionID != canonical {
			extra = append(extra, rem.SessionID)
		}
		if rem.PeerPrefix != "" && rem.SessionID != "" {
			extra = append(extra, "peer:"+rem.PeerPrefix+":"+rem.SessionID)
		}
		addPeer(canonical, extra...)
	}
	slices.Sort(r.allIDs)
	return r
}

func stripPeerOwnerSuffix(s string) string {
	s = strings.TrimSpace(s)
	if base, _, ok := strings.Cut(s, " ("); ok {
		s = strings.TrimSpace(base)
	}
	if base, _, ok := strings.Cut(s, "/@"); ok {
		s = strings.TrimSpace(base)
	}
	return s
}

func (r workspacePeerResolver) resolve(raw string) (string, bool) {
	s := strings.TrimSpace(raw)
	if s == "" || strings.EqualFold(s, "unattributed") || strings.EqualFold(s, "all") || strings.EqualFold(s, "system") {
		return "", false
	}
	if canonical, ok := r.aliases[s]; ok {
		return canonical, true
	}
	// Strip member suffix ("swm-1/@w1") or tag suffix ("solo-1 (label)", "swm-1 (worktree)").
	if cand := stripPeerOwnerSuffix(s); cand != "" {
		if canonical, hit := r.aliases[cand]; hit {
			return canonical, true
		}
	}
	return "", false
}

func (r workspacePeerResolver) cleanOwnerTag(raw string) string {
	if resolved, ok := r.resolve(raw); ok {
		return resolved
	}
	s := strings.TrimSpace(raw)
	if s == "" || strings.EqualFold(s, "unattributed") {
		return ""
	}
	return stripPeerOwnerSuffix(s)
}

type graphLinkKey struct{ from, to, kind string }

type graphOverlapAcc struct {
	path   string
	owners []string
	seq    uint64
	body   string
}

type graphTopologyAcc struct {
	resolver workspacePeerResolver
	linkMap  map[graphLinkKey]*WorkspaceGraphLink
	overlaps map[string]*graphOverlapAcc
}

func newGraphTopologyAcc(resolver workspacePeerResolver) *graphTopologyAcc {
	return &graphTopologyAcc{
		resolver: resolver,
		linkMap:  make(map[graphLinkKey]*WorkspaceGraphLink),
		overlaps: make(map[string]*graphOverlapAcc),
	}
}

func (a *graphTopologyAcc) upsertLink(from, to, kind, intent, label, body string, seq uint64, paths []string) {
	if from == "" || to == "" || from == to {
		return
	}
	if kind == wsGraphLinkOverlap && from > to {
		from, to = to, from
	}
	k := graphLinkKey{from: from, to: to, kind: kind}
	cur := a.linkMap[k]
	if cur == nil {
		cur = &WorkspaceGraphLink{From: from, To: to, Kind: kind}
		a.linkMap[k] = cur
	}
	if seq >= cur.Seq {
		cur.Seq = max(cur.Seq, seq)
		if intent != "" {
			cur.Intent = intent
		}
		if label != "" {
			cur.Label = label
		}
		if body != "" {
			cur.Body = truncateRunesEllipsis(strings.TrimSpace(body), maxLinkBodyRunes)
		}
	}
	for _, p := range paths {
		if p = strings.TrimSpace(p); p != "" && !slices.Contains(cur.Paths, p) {
			cur.Paths = append(cur.Paths, p)
		}
	}
}

func (a *graphTopologyAcc) recordOverlap(key, path string, owners []string, seq uint64, body string) {
	acc := a.overlaps[key]
	if acc == nil {
		acc = &graphOverlapAcc{path: path, owners: []string{}}
		a.overlaps[key] = acc
	}
	for _, o := range owners {
		if o = strings.TrimSpace(o); o != "" && !slices.Contains(acc.owners, o) {
			acc.owners = append(acc.owners, o)
		}
	}
	if seq > acc.seq || (acc.seq == 0 && seq == 0 && acc.body == "" && body != "") {
		acc.seq = max(acc.seq, seq)
		if body != "" {
			acc.body = truncateRunesEllipsis(strings.TrimSpace(body), maxLinkBodyRunes)
		}
	}
}

func (a *graphTopologyAcc) linkOverlapOwners(owners []string, path, body string, seq uint64) {
	var known []string
	for _, o := range owners {
		if resolved, ok := a.resolver.resolve(o); ok && !slices.Contains(known, resolved) {
			known = append(known, resolved)
		}
	}
	slices.Sort(known)
	var paths []string
	if path != "" {
		paths = []string{path}
	}
	for i := 0; i < len(known); i++ {
		for j := i + 1; j < len(known); j++ {
			a.upsertLink(known[i], known[j], wsGraphLinkOverlap, "", path, body, seq, paths)
		}
	}
}

func buildGraphLinksAndOverlaps(
	swarms []WorkspaceGraphSwarm,
	snapshots map[string]*swarm.SwarmSnapshot,
	report *swarm.WorkspaceStatusReport,
	events []swarm.WorkspaceEvent,
	resolver workspacePeerResolver,
) ([]WorkspaceGraphLink, []WorkspaceGraphOverlap) {
	acc := newGraphTopologyAcc(resolver)
	knownSwarms, rootOf := addLineageGraphLinks(acc, swarms, snapshots)
	collectBusAndOverlapEvents(acc, events, knownSwarms, rootOf)
	collectLeaseAndDirtyOverlaps(acc, report)
	return finalizeGraphLinksAndOverlaps(acc)
}

func addLineageGraphLinks(
	acc *graphTopologyAcc,
	swarms []WorkspaceGraphSwarm,
	snapshots map[string]*swarm.SwarmSnapshot,
) (map[string]bool, func(string) string) {
	knownSwarms := make(map[string]bool, len(swarms))
	parentOf := make(map[string]string, len(swarms))
	for _, sw := range swarms {
		knownSwarms[sw.SwarmID] = true
		if sw.ParentSwarmID != "" {
			parentOf[sw.SwarmID] = sw.ParentSwarmID
		}
	}
	for _, sw := range swarms {
		if sw.ParentSwarmID != "" && knownSwarms[sw.ParentSwarmID] {
			acc.upsertLink(sw.ParentSwarmID, sw.SwarmID, wsGraphLinkLineage, "", "child", "", 0, nil)
		}
		if snap := snapshots[sw.SwarmID]; snap != nil && snap.Lineage != nil {
			for _, childID := range snap.Lineage.ChildSwarmIDs {
				if childID != "" && knownSwarms[childID] {
					if parentOf[childID] == "" {
						parentOf[childID] = sw.SwarmID
					}
					acc.upsertLink(sw.SwarmID, childID, wsGraphLinkLineage, "", "child", "", 0, nil)
				}
			}
		}
	}
	rootOf := func(id string) string {
		if snap := snapshots[id]; snap != nil && snap.Lineage != nil && snap.Lineage.RootSwarmID != "" {
			return snap.Lineage.RootSwarmID
		}
		cur := id
		for step := 0; step < len(swarms) && parentOf[cur] != ""; step++ {
			cur = parentOf[cur]
		}
		return cur
	}
	return knownSwarms, rootOf
}

func collectBusAndOverlapEvents(acc *graphTopologyAcc, events []swarm.WorkspaceEvent, knownSwarms map[string]bool, rootOf func(string) string) {
	for _, ev := range events {
		if ev.Kind == wsEventCompactionBoundary {
			continue
		}
		if ev.Kind == swarm.WorkspaceEventOverlapNotice {
			owners := make([]string, 0, 2)
			if o1 := acc.resolver.cleanOwnerTag(ev.FromSession); o1 != "" {
				owners = append(owners, o1)
			}
			if toClean := strings.TrimSpace(ev.ToSession); toClean != "" && !strings.EqualFold(toClean, "all") {
				if o2 := acc.resolver.cleanOwnerTag(toClean); o2 != "" && !slices.Contains(owners, o2) {
					owners = append(owners, o2)
				}
			}
			if len(ev.Paths) == 0 {
				acc.recordOverlap(fmt.Sprintf("__notice_%d", ev.Seq), "", owners, ev.Seq, ev.Body)
				acc.linkOverlapOwners(owners, "", ev.Body, ev.Seq)
				continue
			}
			for _, p := range ev.Paths {
				p = strings.TrimSpace(p)
				acc.recordOverlap(p, p, owners, ev.Seq, ev.Body)
				acc.linkOverlapOwners(owners, p, ev.Body, ev.Seq)
			}
			continue
		}

		isBusEvent := ev.Kind == swarm.WorkspaceEventMessage ||
			ev.Kind == swarm.WorkspaceEventLeaseRequest ||
			ev.Kind == swarm.WorkspaceEventLeaseYielded ||
			(ev.Kind == swarm.WorkspaceEventNote && strings.EqualFold(ev.Intent, "handoff"))
		fromID, fromKnown := acc.resolver.resolve(ev.FromSession)
		if !isBusEvent || !fromKnown {
			continue
		}

		intent := strings.TrimSpace(ev.Intent)
		lbl := cmp.Or(intent, ev.Kind)
		body := cmp.Or(strings.TrimSpace(ev.Body), strings.TrimSpace(ev.Title))
		toRaw := strings.TrimSpace(ev.ToSession)
		if toRaw != "" && !strings.EqualFold(toRaw, "all") {
			if toID, toKnown := acc.resolver.resolve(toRaw); toKnown && toID != fromID {
				acc.upsertLink(fromID, toID, wsGraphLinkBus, intent, lbl, body, ev.Seq, ev.Paths)
			}
			continue
		}
		fromRoot := ""
		if knownSwarms[fromID] {
			fromRoot = rootOf(fromID)
		}
		for _, peerID := range acc.resolver.allIDs {
			if peerID == fromID || (fromRoot != "" && knownSwarms[peerID] && rootOf(peerID) == fromRoot) {
				continue
			}
			acc.upsertLink(fromID, peerID, wsGraphLinkBus, intent, lbl, body, ev.Seq, ev.Paths)
		}
	}
}

func collectLeaseAndDirtyOverlaps(acc *graphTopologyAcc, report *swarm.WorkspaceStatusReport) {
	if report == nil {
		return
	}
	if len(report.Leases) > 0 {
		type leaseItem struct{ path, owner string }
		items := make([]leaseItem, 0, len(report.Leases))
		exactOwners := make(map[string][]string)
		for _, l := range report.Leases {
			p := strings.TrimSpace(l.Path)
			owner := acc.resolver.cleanOwnerTag(l.SwarmID)
			if p == "" || owner == "" {
				continue
			}
			items = append(items, leaseItem{path: p, owner: owner})
			if !slices.Contains(exactOwners[p], owner) {
				exactOwners[p] = append(exactOwners[p], owner)
			}
		}
		for p, owners := range exactOwners {
			if len(owners) >= 2 {
				acc.recordOverlap(p, p, owners, 0, "")
				acc.linkOverlapOwners(owners, p, "", 0)
			}
		}
		for i := 0; i < len(items); i++ {
			for j := i + 1; j < len(items); j++ {
				if items[i].owner == items[j].owner || items[i].path == items[j].path || !pathsPrefixOverlap(items[i].path, items[j].path) {
					continue
				}
				specific := moreSpecificPath(items[i].path, items[j].path)
				pair := []string{items[i].owner, items[j].owner}
				acc.recordOverlap(specific, specific, pair, 0, "")
				acc.linkOverlapOwners(pair, specific, "", 0)
			}
		}
	}

	for _, df := range report.DirtyFiles {
		p := strings.TrimSpace(df.Path)
		if p == "" {
			continue
		}
		var owners []string
		for _, rawOwner := range df.Owners {
			if clean := acc.resolver.cleanOwnerTag(rawOwner); clean != "" && !slices.Contains(owners, clean) {
				owners = append(owners, clean)
			}
		}
		if len(owners) >= 2 {
			acc.recordOverlap(p, p, owners, 0, "")
			acc.linkOverlapOwners(owners, p, "", 0)
		}
	}
}

func finalizeGraphLinksAndOverlaps(acc *graphTopologyAcc) ([]WorkspaceGraphLink, []WorkspaceGraphOverlap) {
	links := make([]WorkspaceGraphLink, 0, len(acc.linkMap))
	for _, l := range acc.linkMap {
		if len(l.Paths) > 1 {
			slices.Sort(l.Paths)
		}
		links = append(links, *l)
	}
	slices.SortFunc(links, func(a, b WorkspaceGraphLink) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.From, b.From), cmp.Compare(a.To, b.To))
	})

	overlaps := make([]WorkspaceGraphOverlap, 0, len(acc.overlaps))
	for _, ov := range acc.overlaps {
		slices.Sort(ov.owners)
		body := ov.body
		if body == "" {
			body = fmt.Sprintf("Shared path overlap (%s)", strings.Join(ov.owners, ", "))
		}
		body = truncateRunesEllipsis(body, maxLinkBodyRunes)
		overlaps = append(overlaps, WorkspaceGraphOverlap{
			Path:   ov.path,
			Owners: ov.owners,
			Seq:    ov.seq,
			Body:   body,
		})
	}
	slices.SortFunc(overlaps, func(a, b WorkspaceGraphOverlap) int {
		return cmp.Or(cmp.Compare(b.Seq, a.Seq), cmp.Compare(a.Path, b.Path))
	})
	return links, overlaps
}

func pathsPrefixOverlap(a, b string) bool {
	if a == "." || b == "." || a == b {
		return true
	}
	return strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

func moreSpecificPath(a, b string) string {
	if a == "." {
		return b
	}
	if b == "." {
		return a
	}
	if len(b) > len(a) {
		return b
	}
	return a
}
