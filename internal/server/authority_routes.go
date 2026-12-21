package server

import (
	"bytes"
	"cmp"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

type authorityPersistedConfig struct {
	ClusterID string   `json:"cluster_id"`
	Mode      string   `json:"mode"`
	Members   []string `json:"members"`
}

type trackedAuthorityCluster struct {
	swarmID         string
	lastAccess      time.Time
	pendingProposal *nex.ConsensusProposal
	lockedQC        *nex.QuorumCertificate
	vcVotes         map[uint64]map[string]nex.ViewChangeVote
}

const (
	maxTrackedAuthorityClusters = 128
	authorityTrackerIdleTTL     = 10 * time.Minute
)

type authorityClusterTracker struct {
	mu       sync.Mutex
	clusters map[string]*trackedAuthorityCluster
}

func newAuthorityClusterTracker() *authorityClusterTracker {
	return &authorityClusterTracker{clusters: make(map[string]*trackedAuthorityCluster)}
}

func (s *Server) authorityTracker() *authorityClusterTracker {
	if s == nil || s.authorityState == nil {
		return nil
	}
	t, _ := s.authorityState.(*authorityClusterTracker)
	return t
}

func (t *authorityClusterTracker) clusterCount() int {
	if t == nil {
		return 0
	}
	t.mu.Lock()
	n := len(t.clusters)
	t.mu.Unlock()
	return n
}

func (t *authorityClusterTracker) entryLocked(clusterID string) *trackedAuthorityCluster {
	if t.clusters == nil {
		t.clusters = make(map[string]*trackedAuthorityCluster)
	}
	e := t.clusters[clusterID]
	if e == nil {
		e = &trackedAuthorityCluster{vcVotes: make(map[uint64]map[string]nex.ViewChangeVote)}
		t.clusters[clusterID] = e
	}
	e.lastAccess = time.Now()
	return e
}

func (t *authorityClusterTracker) bindSwarm(clusterID, swarmID string) {
	if t == nil || clusterID == "" || swarmID == "" {
		return
	}
	t.mu.Lock()
	if e := t.clusters[clusterID]; e != nil {
		e.swarmID = swarmID
		e.lastAccess = time.Now()
	}
	t.mu.Unlock()
}

func (t *authorityClusterTracker) removeCluster(clusterID string) {
	if t == nil || clusterID == "" {
		return
	}
	t.mu.Lock()
	delete(t.clusters, clusterID)
	t.mu.Unlock()
}

func (t *authorityClusterTracker) removeSwarm(swarmID string) {
	if t == nil || swarmID == "" {
		return
	}
	t.mu.Lock()
	for cid, e := range t.clusters {
		if e == nil || e.swarmID == swarmID {
			delete(t.clusters, cid)
		}
	}
	t.mu.Unlock()
}

func (t *authorityClusterTracker) pruneTerminal(swarms *swarm.Manager) {
	if t == nil {
		return
	}
	type candidate struct {
		cid, sid   string
		lastAccess time.Time
	}
	t.mu.Lock()
	if len(t.clusters) == 0 {
		t.mu.Unlock()
		return
	}
	now := time.Now()
	var check []candidate
	for cid, e := range t.clusters {
		if e == nil {
			delete(t.clusters, cid)
			continue
		}
		if e.swarmID == "" && !e.lastAccess.IsZero() && now.Sub(e.lastAccess) > authorityTrackerIdleTTL {
			delete(t.clusters, cid)
			continue
		}
		if e.swarmID != "" {
			check = append(check, candidate{cid: cid, sid: e.swarmID, lastAccess: e.lastAccess})
		}
	}
	t.mu.Unlock()

	if swarms != nil {
		var dead []string
		for _, c := range check {
			snap, ok := swarms.GetSwarm(c.sid)
			if !ok || snap == nil || isTerminalSwarmStatus(snap.Status) {
				dead = append(dead, c.cid)
			}
		}
		if len(dead) > 0 {
			t.mu.Lock()
			for _, cid := range dead {
				delete(t.clusters, cid)
			}
			t.mu.Unlock()
		}
	}

	t.mu.Lock()
	for len(t.clusters) > maxTrackedAuthorityClusters {
		var oldestCID string
		var oldestAt time.Time
		for cid, e := range t.clusters {
			ts := time.Time{}
			if e != nil {
				ts = e.lastAccess
			}
			if oldestCID == "" || ts.Before(oldestAt) {
				oldestCID, oldestAt = cid, ts
			}
		}
		if oldestCID == "" {
			break
		}
		delete(t.clusters, oldestCID)
	}
	t.mu.Unlock()
}

func (t *authorityClusterTracker) recordProposal(clusterID string, p nex.ConsensusProposal) {
	if t == nil || clusterID == "" {
		return
	}
	cp := p.Clone()
	t.mu.Lock()
	t.entryLocked(clusterID).pendingProposal = &cp
	t.mu.Unlock()
}

func (t *authorityClusterTracker) recordLockedQC(clusterID string, qc nex.QuorumCertificate) {
	if t == nil || clusterID == "" {
		return
	}
	cp := qc.Clone()
	t.mu.Lock()
	e := t.entryLocked(clusterID)
	if e.lockedQC == nil || e.lockedQC.Height != cp.Height || cp.View >= e.lockedQC.View {
		e.lockedQC = &cp
	}
	t.mu.Unlock()
}

func (t *authorityClusterTracker) clearForCommit(clusterID string, committedHeight uint64) {
	if t == nil || clusterID == "" {
		return
	}
	t.mu.Lock()
	if e := t.clusters[clusterID]; e != nil {
		if e.pendingProposal != nil && e.pendingProposal.Height <= committedHeight {
			e.pendingProposal = nil
		}
		if e.lockedQC != nil && e.lockedQC.Height <= committedHeight {
			e.lockedQC = nil
		}
		for view, byVoter := range e.vcVotes {
			for voter, v := range byVoter {
				if v.CommittedHeight < committedHeight {
					delete(byVoter, voter)
				}
			}
			if len(byVoter) == 0 {
				delete(e.vcVotes, view)
			}
		}
		if e.pendingProposal == nil && e.lockedQC == nil && len(e.vcVotes) == 0 {
			delete(t.clusters, clusterID)
		}
	}
	t.mu.Unlock()
}

func (t *authorityClusterTracker) clearForViewChange(clusterID string, newView uint64, highQC *nex.QuorumCertificate) {
	if t == nil || clusterID == "" {
		return
	}
	t.mu.Lock()
	e := t.entryLocked(clusterID)
	e.pendingProposal = nil
	for view := range e.vcVotes {
		if view <= newView {
			delete(e.vcVotes, view)
		}
	}
	if highQC != nil {
		cp := highQC.Clone()
		if e.lockedQC == nil || e.lockedQC.Height != cp.Height || cp.View >= e.lockedQC.View {
			e.lockedQC = &cp
		}
	}
	t.mu.Unlock()
}

func (t *authorityClusterTracker) addViewChangeVotes(clusterID string, targetView uint64, votes []nex.ViewChangeVote) ([]nex.ViewChangeVote, error) {
	if t == nil || clusterID == "" {
		return nil, errors.New("authority tracker unavailable")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	e := t.entryLocked(clusterID)
	byVoter := e.vcVotes[targetView]
	if byVoter == nil {
		byVoter = make(map[string]nex.ViewChangeVote)
		e.vcVotes[targetView] = byVoter
	}
	for _, v := range votes {
		if prev, exists := byVoter[v.VoterID]; exists {
			if !bytes.Equal(prev.Signature, v.Signature) {
				return nil, fmt.Errorf("%w: conflicting view-change vote from %q for view %d", nex.ErrEquivocation, v.VoterID, targetView)
			}
			continue
		}
		byVoter[v.VoterID] = v.Clone()
	}
	return sortedViewChangeVotes(byVoter), nil
}

func (t *authorityClusterTracker) bufferedViewChangeVotes(clusterID string, targetView uint64) []nex.ViewChangeVote {
	if t == nil || clusterID == "" {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	e := t.clusters[clusterID]
	if e == nil {
		return nil
	}
	return sortedViewChangeVotes(e.vcVotes[targetView])
}

func (t *authorityClusterTracker) latestBufferedViewChangeTarget(clusterID string, minView uint64) uint64 {
	if t == nil || clusterID == "" {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	e := t.clusters[clusterID]
	if e == nil {
		return 0
	}
	var best uint64
	for view, byVoter := range e.vcVotes {
		if view > minView && len(byVoter) > 0 && view > best {
			best = view
		}
	}
	return best
}

func sortedViewChangeVotes(byVoter map[string]nex.ViewChangeVote) []nex.ViewChangeVote {
	if len(byVoter) == 0 {
		return nil
	}
	ids := make([]string, 0, len(byVoter))
	for id := range byVoter {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	out := make([]nex.ViewChangeVote, 0, len(ids))
	for _, id := range ids {
		out = append(out, byVoter[id].Clone())
	}
	return out
}

func (t *authorityClusterTracker) resolveState(
	clusterID string,
	st *swarm.V3AuthorityClusterStatus,
	logMgr *swarm.V3AuthorityLogManager,
) (lockedQC *nex.QuorumCertificate, pendingPrepareQC *nex.QuorumCertificate, pendingProposal *nex.ConsensusProposal) {
	if st == nil || logMgr == nil {
		return nil, nil, nil
	}
	if prepQC, ok, err := logMgr.PendingPrepareQC(clusterID); err == nil && ok {
		cp := prepQC.Clone()
		pendingPrepareQC = &cp
	}
	var liveLocked *nex.QuorumCertificate
	if lockedProp, err := logMgr.NextLockedProposal(clusterID); err == nil && lockedProp.JustifyQC != nil {
		cp := lockedProp.JustifyQC.Clone()
		liveLocked = &cp
	}
	if t == nil {
		if liveLocked != nil {
			return liveLocked, pendingPrepareQC, nil
		}
		if pendingPrepareQC != nil {
			cp := pendingPrepareQC.Clone()
			return &cp, pendingPrepareQC, nil
		}
		return nil, pendingPrepareQC, nil
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	e := t.clusters[clusterID]
	if e == nil {
		if liveLocked == nil && pendingPrepareQC == nil {
			return nil, nil, nil
		}
		e = t.entryLocked(clusterID)
	} else {
		e.lastAccess = time.Now()
	}
	if e.pendingProposal != nil && (e.pendingProposal.View != st.View || e.pendingProposal.Height != st.Height+1) {
		e.pendingProposal = nil
	}
	if e.lockedQC != nil && e.lockedQC.Height != st.Height+1 {
		e.lockedQC = nil
	}
	if liveLocked != nil {
		cp := liveLocked.Clone()
		e.lockedQC = &cp
	} else if pendingPrepareQC != nil && (e.lockedQC == nil || pendingPrepareQC.View >= e.lockedQC.View) {
		cp := pendingPrepareQC.Clone()
		e.lockedQC = &cp
	}
	if e.lockedQC != nil {
		cp := e.lockedQC.Clone()
		lockedQC = &cp
	}
	if e.pendingProposal != nil {
		cp := e.pendingProposal.Clone()
		pendingProposal = &cp
	}
	return lockedQC, pendingPrepareQC, pendingProposal
}

type authorityCallerContext struct {
	swarms           *swarm.Manager
	logMgr           *swarm.V3AuthorityLogManager
	swarmID          string
	snap             *swarm.SwarmSnapshot
	status           *swarm.V3AuthorityClusterStatus
	clusterID        string
	authorityMembers []string
	isExec           bool
	execCtx          verifiedExecContext
}

type (
	authorityStatusResp struct {
		SwarmID          string                     `json:"swarm_id"`
		ClusterID        string                     `json:"cluster_id,omitempty"`
		ConsensusMode    string                     `json:"consensus_mode"`
		AuthorityMembers []string                   `json:"authority_members"`
		Authorities      *nex.AuthoritySet          `json:"authorities,omitempty"`
		QuorumSize       int                        `json:"quorum_size,omitempty"`
		MaxFaults        int                        `json:"max_faults,omitempty"`
		Leader           *nex.AuthorityMember       `json:"leader,omitempty"`
		EpochHeight      uint64                     `json:"epoch_height"`
		EpochHead        string                     `json:"epoch_head"`
		StateRoot        string                     `json:"state_root"`
		CurrentView      uint64                     `json:"current_view"`
		LockedQC         *nex.QuorumCertificate     `json:"locked_qc,omitempty"`
		PendingPrepareQC *nex.QuorumCertificate     `json:"pending_prepare_qc,omitempty"`
		PendingProposal  *nex.ConsensusProposal     `json:"pending_proposal,omitempty"`
		Equivocations    []nex.EquivocationEvidence `json:"equivocations"`
	}

	authorityProposalReq struct {
		Action       string                 `json:"action"`
		Proposal     *nex.ConsensusProposal `json:"proposal,omitempty"`
		Checkpoint   json.RawMessage        `json:"checkpoint,omitempty"`
		View         uint64                 `json:"view,omitempty"`
		StateRoot    string                 `json:"state_root,omitempty"`
		PayloadHash  string                 `json:"payload_hash,omitempty"`
		TimestampUTC time.Time              `json:"timestamp_utc,omitempty"`
	}

	authorityProposalResp struct {
		OK          bool                   `json:"ok"`
		Proposal    *nex.ConsensusProposal `json:"proposal,omitempty"`
		EpochHeight uint64                 `json:"epoch_height"`
		EpochHead   string                 `json:"epoch_head"`
	}

	authorityVoteReq struct {
		Action    string                 `json:"action"`
		Vote      *nex.ConsensusVote     `json:"vote,omitempty"`
		PrepareQC *nex.QuorumCertificate `json:"prepare_qc,omitempty"`
	}

	authorityVoteResp struct {
		OK            bool                       `json:"ok"`
		QC            *nex.QuorumCertificate     `json:"qc,omitempty"`
		Committed     bool                       `json:"committed"`
		EpochCommit   *nex.EpochCommit           `json:"epoch_commit,omitempty"`
		Equivocations []nex.EquivocationEvidence `json:"equivocations"`
	}

	authorityViewChangeReq struct {
		Vote    *nex.ViewChangeVote  `json:"vote,omitempty"`
		Votes   []nex.ViewChangeVote `json:"votes,omitempty"`
		NewView uint64               `json:"new_view,omitempty"`
		Advance bool                 `json:"advance,omitempty"`
	}

	authorityViewChangeResp struct {
		OK       bool                   `json:"ok"`
		NewView  uint64                 `json:"new_view"`
		Advanced bool                   `json:"advanced"`
		LockedQC *nex.QuorumCertificate `json:"locked_qc,omitempty"`
	}

	authorityCheckpointReq struct {
		Kind        string           `json:"kind"`
		TaskName    string           `json:"task_name,omitempty"`
		GateID      string           `json:"gate_id,omitempty"`
		Checkpoint  json.RawMessage  `json:"checkpoint,omitempty"`
		EpochCommit *nex.EpochCommit `json:"epoch_commit,omitempty"`
	}

	authorityCheckpointResp struct {
		OK          bool   `json:"ok"`
		EpochHeight uint64 `json:"epoch_height"`
		EpochHead   string `json:"epoch_head"`
		StateRoot   string `json:"state_root"`
	}
)

func normalizeAuthorityMemberName(s string) string {
	s = strings.ToLower(strings.TrimPrefix(strings.TrimSpace(s), "@"))
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		}
	}
	out := strings.Trim(b.String(), "-_")
	if len(out) > 28 {
		out = out[:28]
	}
	return out
}

func (s *Server) loadAuthorityConfigFromDisk(swarmID string) (authorityPersistedConfig, bool) {
	if s == nil || strings.TrimSpace(s.cfg.DataDir) == "" {
		return authorityPersistedConfig{}, false
	}
	sid := strings.TrimSpace(swarmID)
	if sid == "" || sid == "." || sid == ".." || strings.ContainsAny(sid, "/\\") {
		return authorityPersistedConfig{}, false
	}
	raw, err := os.ReadFile(filepath.Join(s.cfg.DataDir, "swarms", sid, "authority_config.json"))
	if err != nil {
		return authorityPersistedConfig{}, false
	}
	var cfg authorityPersistedConfig
	if json.Unmarshal(raw, &cfg) != nil || len(cfg.Members) == 0 {
		return authorityPersistedConfig{}, false
	}
	norm := make([]string, 0, len(cfg.Members))
	for _, m := range cfg.Members {
		if n := normalizeAuthorityMemberName(m); n != "" {
			norm = append(norm, n)
		}
	}
	cfg.Members = norm
	return cfg, len(cfg.Members) > 0
}

func resolveAuthorityMemberNames(snap *swarm.SwarmSnapshot, st *swarm.V3AuthorityClusterStatus, cfg authorityPersistedConfig, hasCfg bool) []string {
	if hasCfg && len(cfg.Members) > 0 {
		return slices.Clone(cfg.Members)
	}
	if st == nil {
		return []string{}
	}
	pubToName := make(map[string]string)
	if snap != nil {
		for _, mem := range snap.Members {
			if mem != nil && mem.PublicID != "" && mem.Name != "" {
				pubToName[mem.PublicID] = mem.Name
			}
		}
	}
	out := make([]string, 0, len(st.Authorities.Members))
	for _, am := range st.Authorities.Members {
		out = append(out, firstNonEmpty(pubToName[am.ID], am.ID))
	}
	return nonNilSlice(out)
}

func (s *Server) requireAuthorityContext(w http.ResponseWriter, r *http.Request) (authorityCallerContext, bool) {
	swarms, ok := s.requireSwarms(w)
	if !ok {
		return authorityCallerContext{}, false
	}
	swarmID := r.PathValue("id")
	ec, isExec := execContextFromRequest(r)
	if isExec {
		if ec.Claims.SwarmID != swarmID {
			writeErr(w, http.StatusForbidden, "exec token swarm scope forbids this authority endpoint")
			return authorityCallerContext{}, false
		}
		if _, err := swarms.VerifyExecMemberBinding(ec.Claims); err != nil {
			writeErr(w, http.StatusUnauthorized, "unauthorized")
			return authorityCallerContext{}, false
		}
	} else if strings.TrimSpace(r.Header.Get(execauth.HeaderExecToken)) != "" {
		writeErr(w, http.StatusForbidden, "conflicting exec token header")
		return authorityCallerContext{}, false
	}

	snap, ok := swarms.GetSwarm(swarmID)
	if !ok {
		if isExec {
			writeErr(w, http.StatusForbidden, "caller is not a swarm authority member")
			return authorityCallerContext{}, false
		}
		writeErr(w, http.StatusNotFound, "swarm not found")
		return authorityCallerContext{}, false
	}

	authCfg, hasCfg := s.loadAuthorityConfigFromDisk(snap.SwarmID)
	st, stErr := swarms.SwarmAuthorityClusterStatus(snap.SwarmID, false)
	if stErr != nil || st == nil {
		if isExec {
			callerName := normalizeAuthorityMemberName(ec.Claims.MemberName)
			if (snap.ConsensusMode == swarm.ConsensusModeMajority || snap.ConsensusMode == swarm.ConsensusModeBFT) &&
				hasCfg && slices.Contains(authCfg.Members, callerName) {
				writeErr(w, http.StatusConflict, "authority cluster not initialized yet")
				return authorityCallerContext{}, false
			}
			writeErr(w, http.StatusForbidden, "caller is not a swarm authority member")
			return authorityCallerContext{}, false
		}
		if stErr == nil {
			writeErr(w, http.StatusNotFound, "authority cluster not found")
			return authorityCallerContext{}, false
		}
		if errors.Is(stErr, swarm.ErrV3AuthorityClusterNotFound) {
			writeErr(w, http.StatusNotFound, stErr.Error())
			return authorityCallerContext{}, false
		}
		writeErr(w, statusForAuthorityErr(stErr), stErr.Error())
		return authorityCallerContext{}, false
	}

	members := resolveAuthorityMemberNames(snap, st, authCfg, hasCfg)
	if isExec {
		if !st.Authorities.Contains(ec.Claims.PublicID) {
			writeErr(w, http.StatusForbidden, "caller is not in swarm authority_members")
			return authorityCallerContext{}, false
		}
		callerName := normalizeAuthorityMemberName(ec.Claims.MemberName)
		if hasCfg && len(authCfg.Members) > 0 && !slices.Contains(authCfg.Members, callerName) {
			writeErr(w, http.StatusForbidden, "caller is not in swarm authority_members")
			return authorityCallerContext{}, false
		}
	}

	if tr := s.authorityTracker(); tr != nil {
		if isTerminalSwarmStatus(snap.Status) {
			tr.removeCluster(st.ClusterID)
		} else {
			tr.bindSwarm(st.ClusterID, snap.SwarmID)
			if tr.clusterCount() > 16 {
				tr.pruneTerminal(swarms)
			}
		}
	}

	return authorityCallerContext{
		swarms:           swarms,
		logMgr:           swarms.V3AuthorityLogs(),
		swarmID:          snap.SwarmID,
		snap:             snap,
		status:           st,
		clusterID:        st.ClusterID,
		authorityMembers: members,
		isExec:           isExec,
		execCtx:          ec,
	}, true
}

func statusForAuthorityErr(err error) int {
	if err == nil {
		return http.StatusOK
	}
	var eqErr *nex.EquivocationError
	switch {
	case errors.As(err, &eqErr),
		errors.Is(err, nex.ErrEquivocation),
		errors.Is(err, nex.ErrSafetyLockViolation),
		errors.Is(err, nex.ErrStaleView),
		errors.Is(err, nex.ErrStaleHeight),
		errors.Is(err, nex.ErrPrevCommitMismatch),
		errors.Is(err, nex.ErrProposalConflict),
		errors.Is(err, nex.ErrNoActiveProposal),
		errors.Is(err, nex.ErrProposalMismatch),
		errors.Is(err, nex.ErrMissingPrepareQC),
		errors.Is(err, nex.ErrInsufficientQuorum),
		errors.Is(err, nex.ErrDuplicateSigner),
		errors.Is(err, nex.ErrCheckpointMismatch):
		return http.StatusConflict
	case errors.Is(err, swarm.ErrV3AuthorityClusterNotFound):
		return http.StatusNotFound
	default:
		return statusForSwarmErr(err, http.StatusBadRequest)
	}
}

func (s *Server) handleAuthorityStatus(w http.ResponseWriter, r *http.Request) {
	ac, ok := s.requireAuthorityContext(w, r)
	if !ok {
		return
	}
	lockedQC, pendingPrepQC, pendingProp := s.authorityTracker().resolveState(ac.clusterID, ac.status, ac.logMgr)
	authSet := ac.status.Authorities.Clone()
	leader := ac.status.Leader.Clone()
	mode := firstNonEmpty(string(ac.status.Mode), ac.snap.ConsensusMode)
	writeJSON(w, http.StatusOK, authorityStatusResp{
		SwarmID:          ac.swarmID,
		ClusterID:        ac.clusterID,
		ConsensusMode:    mode,
		AuthorityMembers: nonNilSlice(ac.authorityMembers),
		Authorities:      &authSet,
		QuorumSize:       ac.status.QuorumSize,
		MaxFaults:        ac.status.MaxFaults,
		Leader:           &leader,
		EpochHeight:      ac.status.Height,
		EpochHead:        ac.status.HeadHash,
		StateRoot:        ac.status.StateRoot,
		CurrentView:      ac.status.View,
		LockedQC:         lockedQC,
		PendingPrepareQC: pendingPrepQC,
		PendingProposal:  pendingProp,
		Equivocations:    nonNilSlice(ac.status.Equivocations),
	})
}

type proposalCheckpointInput struct {
	Domain       nex.CheckpointDomain   `json:"domain"`
	Entries      []nex.StateRootEntry   `json:"entries"`
	SummaryHash  string                 `json:"summary_hash"`
	StateRoot    string                 `json:"state_root"`
	PayloadHash  string                 `json:"payload_hash"`
	TimestampUTC time.Time              `json:"timestamp_utc"`
	Payload      *nex.CheckpointPayload `json:"payload"`
}

func computeNextCumulativeStateRoot(logMgr *swarm.V3AuthorityLogManager, clusterID string, extra []nex.StateRootEntry) (string, error) {
	cps, err := logMgr.Checkpoints(clusterID)
	if err != nil {
		return "", err
	}
	type srKey struct {
		domain   nex.CheckpointDomain
		objectID string
	}
	roots := make(map[srKey]string)
	for _, cp := range cps {
		for _, e := range cp.Payload.Entries {
			roots[srKey{domain: e.Domain, objectID: e.ObjectID}] = e.Head
		}
	}
	for _, e := range extra {
		roots[srKey{domain: e.Domain, objectID: e.ObjectID}] = e.Head
	}
	merged := make([]nex.StateRootEntry, 0, len(roots))
	for k, head := range roots {
		merged = append(merged, nex.StateRootEntry{Domain: k.domain, ObjectID: k.objectID, Head: head})
	}
	return nex.ComputeCumulativeStateRoot(merged)
}

func (s *Server) handleAuthorityProposal(w http.ResponseWriter, r *http.Request) {
	ac, ok := s.requireAuthorityContext(w, r)
	if !ok {
		return
	}
	var req authorityProposalReq
	if !s.decodeBody(w, r, &req, "") {
		return
	}
	action := strings.ToLower(strings.TrimSpace(req.Action))
	switch action {
	case "next":
		if req.View != 0 && req.View != ac.status.View {
			writeErr(w, http.StatusConflict, fmt.Errorf("%w: view %d != cluster view %d", nex.ErrStaleView, req.View, ac.status.View).Error())
			return
		}
		stateRoot := strings.TrimSpace(req.StateRoot)
		payloadHash := strings.TrimSpace(req.PayloadHash)
		ts := req.TimestampUTC
		if req.Proposal != nil {
			stateRoot = firstNonEmpty(stateRoot, req.Proposal.StateRoot)
			payloadHash = firstNonEmpty(payloadHash, req.Proposal.PayloadHash)
			if ts.IsZero() {
				ts = req.Proposal.TimestampUTC
			}
		}
		if len(bytes.TrimSpace(req.Checkpoint)) > 0 {
			var cpIn proposalCheckpointInput
			if err := json.Unmarshal(req.Checkpoint, &cpIn); err != nil {
				writeErr(w, http.StatusBadRequest, "invalid checkpoint payload: "+err.Error())
				return
			}
			stateRoot = firstNonEmpty(stateRoot, cpIn.StateRoot)
			payloadHash = firstNonEmpty(payloadHash, cpIn.PayloadHash)
			if ts.IsZero() {
				ts = cpIn.TimestampUTC
			}
			var cpPayload nex.CheckpointPayload
			hasPayload := false
			if cpIn.Payload != nil {
				cpPayload = *cpIn.Payload
				hasPayload = true
			} else if cpIn.Domain != "" || len(cpIn.Entries) > 0 || cpIn.SummaryHash != "" {
				cpPayload = nex.CheckpointPayload{Domain: cpIn.Domain, Entries: cpIn.Entries, SummaryHash: cpIn.SummaryHash}
				hasPayload = true
			}
			if hasPayload {
				computedHash, canon, err := nex.ComputeCheckpointPayloadHash(cpPayload)
				if err != nil {
					writeErr(w, http.StatusBadRequest, err.Error())
					return
				}
				if payloadHash != "" && payloadHash != computedHash {
					writeErr(w, http.StatusBadRequest, "payload_hash does not match checkpoint payload")
					return
				}
				payloadHash = computedHash
				if stateRoot == "" {
					sr, srErr := computeNextCumulativeStateRoot(ac.logMgr, ac.clusterID, canon.Entries)
					if srErr != nil {
						writeErr(w, statusForAuthorityErr(srErr), srErr.Error())
						return
					}
					stateRoot = sr
				}
			}
		}
		if stateRoot == "" && ac.status.StateRoot != "" {
			stateRoot = ac.status.StateRoot
		}
		if ts.IsZero() {
			ts = time.Now().UTC()
		}
		prop, err := ac.logMgr.NextProposal(ac.clusterID, stateRoot, payloadHash, ts)
		if err != nil {
			writeErr(w, statusForAuthorityErr(err), err.Error())
			return
		}
		writeJSON(w, http.StatusOK, authorityProposalResp{
			OK: true, Proposal: &prop, EpochHeight: ac.status.Height, EpochHead: ac.status.HeadHash,
		})

	case "next_locked":
		if req.View != 0 && req.View != ac.status.View {
			writeErr(w, http.StatusConflict, fmt.Errorf("%w: view %d != cluster view %d", nex.ErrStaleView, req.View, ac.status.View).Error())
			return
		}
		prop, err := ac.logMgr.NextLockedProposal(ac.clusterID)
		if err != nil {
			writeErr(w, statusForAuthorityErr(err), err.Error())
			return
		}
		writeJSON(w, http.StatusOK, authorityProposalResp{
			OK: true, Proposal: &prop, EpochHeight: ac.status.Height, EpochHead: ac.status.HeadHash,
		})

	case "submit":
		if req.Proposal == nil {
			writeErr(w, http.StatusBadRequest, "proposal is required for action=submit")
			return
		}
		if req.View != 0 && req.Proposal.View != req.View {
			writeErr(w, http.StatusBadRequest, "proposal view does not match request view")
			return
		}
		if err := ac.logMgr.SubmitProposal(ac.clusterID, *req.Proposal); err != nil {
			writeErr(w, statusForAuthorityErr(err), err.Error())
			return
		}
		s.authorityTracker().recordProposal(ac.clusterID, *req.Proposal)
		st := ac.status
		if refreshed, err := ac.logMgr.Status(ac.clusterID, false); err == nil && refreshed != nil {
			st = refreshed
		}
		propCopy := req.Proposal.Clone()
		writeJSON(w, http.StatusOK, authorityProposalResp{
			OK: true, Proposal: &propCopy, EpochHeight: st.Height, EpochHead: st.HeadHash,
		})

	default:
		writeErr(w, http.StatusBadRequest, "unsupported proposal action (want next, next_locked, or submit)")
	}
}

func (s *Server) handleAuthorityVote(w http.ResponseWriter, r *http.Request) {
	ac, ok := s.requireAuthorityContext(w, r)
	if !ok {
		return
	}
	var req authorityVoteReq
	if !s.decodeBody(w, r, &req, "") {
		return
	}
	action := strings.ToLower(strings.TrimSpace(req.Action))
	if action == "" {
		switch {
		case req.Vote != nil && req.PrepareQC == nil:
			action = "vote"
		case req.PrepareQC != nil && req.Vote == nil:
			action = "prepare_qc"
		}
	}
	switch action {
	case "vote":
		if req.Vote == nil {
			writeErr(w, http.StatusBadRequest, "vote is required for action=vote")
			return
		}
		commit, err := ac.logMgr.SubmitVote(ac.clusterID, *req.Vote)
		eqs, _ := ac.logMgr.Equivocations(ac.clusterID)
		if err != nil {
			writeJSON(w, statusForAuthorityErr(err), map[string]any{
				"ok": false, "error": err.Error(), "committed": false, "equivocations": nonNilSlice(eqs),
			})
			return
		}
		if commit != nil {
			s.authorityTracker().clearForCommit(ac.clusterID, commit.Height)
			commitQC := commit.QC()
			commitCopy := commit.Clone()
			writeJSON(w, http.StatusOK, authorityVoteResp{
				OK: true, QC: &commitQC, Committed: true, EpochCommit: &commitCopy, Equivocations: nonNilSlice(eqs),
			})
			return
		}
		var qcPtr *nex.QuorumCertificate
		if prepQC, hasPrep, _ := ac.logMgr.PendingPrepareQC(ac.clusterID); hasPrep {
			s.authorityTracker().recordLockedQC(ac.clusterID, prepQC)
			cp := prepQC.Clone()
			qcPtr = &cp
		}
		writeJSON(w, http.StatusOK, authorityVoteResp{
			OK: true, QC: qcPtr, Committed: false, Equivocations: nonNilSlice(eqs),
		})

	case "prepare_qc":
		if req.PrepareQC == nil {
			writeErr(w, http.StatusBadRequest, "prepare_qc is required for action=prepare_qc")
			return
		}
		err := ac.logMgr.SubmitPrepareQC(ac.clusterID, *req.PrepareQC)
		eqs, _ := ac.logMgr.Equivocations(ac.clusterID)
		if err != nil {
			writeJSON(w, statusForAuthorityErr(err), map[string]any{
				"ok": false, "error": err.Error(), "committed": false, "equivocations": nonNilSlice(eqs),
			})
			return
		}
		s.authorityTracker().recordLockedQC(ac.clusterID, *req.PrepareQC)
		cp := req.PrepareQC.Clone()
		writeJSON(w, http.StatusOK, authorityVoteResp{
			OK: true, QC: &cp, Committed: false, Equivocations: nonNilSlice(eqs),
		})

	default:
		writeErr(w, http.StatusBadRequest, "unsupported vote action (want vote or prepare_qc)")
	}
}

func validateIncomingViewChangeVote(ac authorityCallerContext, v nex.ViewChangeVote) error {
	if v.ClusterID != ac.clusterID {
		return fmt.Errorf("%w: foreign cluster %q", nex.ErrInvalidViewChange, v.ClusterID)
	}
	if v.QuorumMode != ac.status.Mode {
		return fmt.Errorf("%w: quorum mode mismatch", nex.ErrInvalidQuorumMode)
	}
	if v.NewView == 0 || v.NewView <= ac.status.View {
		return fmt.Errorf("%w: new_view %d must exceed current view %d", nex.ErrStaleView, v.NewView, ac.status.View)
	}
	if v.CommittedHeight != ac.status.Height || v.HeadCommitHash != ac.status.HeadHash {
		return fmt.Errorf("%w: view-change vote head mismatch", nex.ErrPrevCommitMismatch)
	}
	if !ac.status.Authorities.Contains(v.VoterID) {
		return fmt.Errorf("%w: voter %q", nex.ErrUnknownAuthority, v.VoterID)
	}
	if len(v.Signature) != ed25519.SignatureSize {
		return fmt.Errorf("%w: invalid view-change vote signature length", nex.ErrInvalidSignature)
	}
	if v.LockedQC != nil {
		if v.LockedQC.Phase != nex.PhasePrepare {
			return fmt.Errorf("%w: locked_qc phase must be %q", nex.ErrInvalidViewChange, nex.PhasePrepare)
		}
		if v.LockedQC.ClusterID != v.ClusterID || v.LockedQC.QuorumMode != v.QuorumMode ||
			v.LockedQC.Height != v.CommittedHeight+1 || v.LockedQC.PrevCommitHash != v.HeadCommitHash ||
			v.LockedQC.View >= v.NewView {
			return fmt.Errorf("%w: locked_qc does not match view-change target", nex.ErrInvalidViewChange)
		}
	}
	// When quorum > 1, probing AdvanceViewWithQuorum with a singleton vote exercises
	// nex's exact VerifyViewChangeVote signature + recursive LockedQC checks without
	// advancing view or mutating cluster state.
	if ac.status.QuorumSize > 1 {
		if _, err := ac.logMgr.AdvanceViewWithQuorum(ac.clusterID, v.NewView, []nex.ViewChangeVote{v}); err != nil && !errors.Is(err, nex.ErrInsufficientQuorum) {
			return err
		}
	}
	return nil
}

func highestLockedQC(votes []nex.ViewChangeVote) *nex.QuorumCertificate {
	var best *nex.QuorumCertificate
	for _, v := range votes {
		if v.LockedQC == nil {
			continue
		}
		if best == nil || v.LockedQC.View > best.View {
			cp := v.LockedQC.Clone()
			best = &cp
		}
	}
	return best
}

func (s *Server) handleAuthorityViewChange(w http.ResponseWriter, r *http.Request) {
	ac, ok := s.requireAuthorityContext(w, r)
	if !ok {
		return
	}
	var req authorityViewChangeReq
	if !s.decodeBody(w, r, &req, "") {
		return
	}
	var incoming []nex.ViewChangeVote
	if req.Vote != nil {
		incoming = append(incoming, *req.Vote)
	}
	incoming = append(incoming, req.Votes...)
	if len(incoming) == 0 && !req.Advance {
		writeErr(w, http.StatusBadRequest, "vote or advance is required")
		return
	}

	targetView := req.NewView
	for _, v := range incoming {
		if targetView == 0 {
			targetView = v.NewView
		} else if v.NewView != targetView {
			writeErr(w, http.StatusBadRequest, "view-change votes must target identical new_view")
			return
		}
		if err := validateIncomingViewChangeVote(ac, v); err != nil {
			writeErr(w, statusForAuthorityErr(err), err.Error())
			return
		}
	}

	var accumulated []nex.ViewChangeVote
	if len(incoming) > 0 {
		var err error
		accumulated, err = s.authorityTracker().addViewChangeVotes(ac.clusterID, targetView, incoming)
		if err != nil {
			writeErr(w, statusForAuthorityErr(err), err.Error())
			return
		}
	} else {
		if targetView == 0 {
			targetView = s.authorityTracker().latestBufferedViewChangeTarget(ac.clusterID, ac.status.View)
		}
		if targetView <= ac.status.View {
			writeErr(w, http.StatusConflict, fmt.Errorf("%w: new_view %d must exceed current view %d", nex.ErrStaleView, targetView, ac.status.View).Error())
			return
		}
		accumulated = s.authorityTracker().bufferedViewChangeVotes(ac.clusterID, targetView)
	}

	if req.Advance && len(accumulated) >= ac.status.QuorumSize {
		if _, err := ac.logMgr.AdvanceViewWithQuorum(ac.clusterID, targetView, accumulated); err != nil {
			writeErr(w, statusForAuthorityErr(err), err.Error())
			return
		}
		s.authorityTracker().clearForViewChange(ac.clusterID, targetView, highestLockedQC(accumulated))
		st := ac.status
		if refreshed, err := ac.logMgr.Status(ac.clusterID, false); err == nil && refreshed != nil {
			st = refreshed
		}
		lockedQC, _, _ := s.authorityTracker().resolveState(ac.clusterID, st, ac.logMgr)
		writeJSON(w, http.StatusOK, authorityViewChangeResp{
			OK: true, NewView: targetView, Advanced: true, LockedQC: lockedQC,
		})
		return
	}

	if req.Advance && len(incoming) == 0 {
		writeErr(w, http.StatusConflict, fmt.Errorf("%w: view-change got %d, need %d", nex.ErrInsufficientQuorum, len(accumulated), ac.status.QuorumSize).Error())
		return
	}

	lockedQC, _, _ := s.authorityTracker().resolveState(ac.clusterID, ac.status, ac.logMgr)
	writeJSON(w, http.StatusOK, authorityViewChangeResp{
		OK: true, NewView: targetView, Advanced: false, LockedQC: lockedQC,
	})
}

func parseAuthorityCheckpointInput(rawCheckpoint json.RawMessage, epochCommit *nex.EpochCommit) (nex.CertifiedCheckpoint, bool, error) {
	var cp nex.CertifiedCheckpoint
	hasPayload := false
	if len(bytes.TrimSpace(rawCheckpoint)) > 0 {
		if err := json.Unmarshal(rawCheckpoint, &cp); err != nil {
			return nex.CertifiedCheckpoint{}, false, fmt.Errorf("invalid checkpoint payload: %w", err)
		}
		if cp.Payload.Domain != "" || len(cp.Payload.Entries) > 0 {
			hasPayload = true
		} else if cp.Commit.CommitHash == "" {
			var payload nex.CheckpointPayload
			if err := json.Unmarshal(rawCheckpoint, &payload); err != nil {
				return nex.CertifiedCheckpoint{}, false, fmt.Errorf("invalid checkpoint payload: %w", err)
			}
			if payload.Domain != "" || len(payload.Entries) > 0 || payload.SummaryHash != "" {
				cp.Payload = payload
				hasPayload = true
			}
		}
	}
	if cp.Commit.CommitHash == "" && epochCommit != nil {
		cp.Commit = epochCommit.Clone()
	}
	return cp, hasPayload, nil
}

func (s *Server) applyOrVerifyCommittedCheckpoint(ac authorityCallerContext, cp nex.CertifiedCheckpoint) (authorityCheckpointResp, int, error) {
	if cp.Commit.CommitHash == "" {
		return authorityCheckpointResp{}, http.StatusBadRequest, errors.New("certified checkpoint or epoch_commit is required")
	}
	if cp.Commit.Height > 0 && cp.Commit.Height <= ac.status.Height {
		commits, err := ac.logMgr.Commits(ac.clusterID)
		if err == nil {
			idx := int(cp.Commit.Height - 1)
			if idx >= 0 && idx < len(commits) {
				existing := commits[idx]
				if existing.CommitHash == cp.Commit.CommitHash &&
					existing.PayloadHash == cp.Commit.PayloadHash &&
					existing.StateRoot == cp.Commit.StateRoot {
					payloadHash, _, pErr := nex.ComputeCheckpointPayloadHash(cp.Payload)
					if pErr != nil {
						return authorityCheckpointResp{}, http.StatusBadRequest, pErr
					}
					if payloadHash != cp.Commit.PayloadHash {
						return authorityCheckpointResp{}, http.StatusConflict, nex.ErrCheckpointMismatch
					}
					if cErr := nex.VerifyEpochSubchain(ac.status.Authorities, cp.Commit.PrevCommitHash, cp.Commit.Height, []nex.EpochCommit{cp.Commit}); cErr != nil {
						return authorityCheckpointResp{}, statusForAuthorityErr(cErr), cErr
					}
					s.authorityTracker().clearForCommit(ac.clusterID, cp.Commit.Height)
					return authorityCheckpointResp{
						OK:          true,
						EpochHeight: ac.status.Height,
						EpochHead:   ac.status.HeadHash,
						StateRoot:   firstNonEmpty(ac.status.StateRoot, existing.StateRoot),
					}, http.StatusOK, nil
				}
			}
		}
	}
	if err := ac.logMgr.ApplyCertifiedCheckpoint(ac.clusterID, cp); err != nil {
		return authorityCheckpointResp{}, statusForAuthorityErr(err), err
	}
	s.authorityTracker().clearForCommit(ac.clusterID, cp.Commit.Height)
	st := ac.status
	if refreshed, err := ac.logMgr.Status(ac.clusterID, false); err == nil && refreshed != nil {
		st = refreshed
	}
	return authorityCheckpointResp{
		OK: true, EpochHeight: st.Height, EpochHead: st.HeadHash, StateRoot: st.StateRoot,
	}, http.StatusOK, nil
}

func (s *Server) handleAuthorityCheckpoint(w http.ResponseWriter, r *http.Request) {
	ac, ok := s.requireAuthorityContext(w, r)
	if !ok {
		return
	}
	var req authorityCheckpointReq
	if !s.decodeBody(w, r, &req, "") {
		return
	}
	cp, hasPayload, err := parseAuthorityCheckpointInput(req.Checkpoint, req.EpochCommit)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}

	kind := strings.ToLower(strings.TrimSpace(req.Kind))
	if kind == "" {
		kind = "certified"
	}
	switch kind {
	case "certified":
		if !hasPayload {
			writeErr(w, http.StatusBadRequest, "checkpoint payload is required for kind=certified")
			return
		}
		resp, status, err := s.applyOrVerifyCommittedCheckpoint(ac, cp)
		if err != nil {
			writeErr(w, status, err.Error())
			return
		}
		writeJSON(w, status, resp)

	case "streaming":
		taskName := strings.TrimSpace(req.TaskName)
		if taskName == "" {
			writeErr(w, http.StatusBadRequest, "task_name is required for kind=streaming")
			return
		}
		t := ac.snap.Tasks[taskName]
		if t == nil {
			writeErr(w, http.StatusNotFound, fmt.Sprintf("task %q not found", taskName))
			return
		}
		proofRep, err := ac.swarms.VerifySwarmWithV3(ac.swarmID, false, false)
		if err != nil {
			writeErr(w, statusForAuthorityErr(err), err.Error())
			return
		}
		var sealedDigest string
		for _, it := range proofRep.Items {
			if it.Kind == "streaming_work_report" && (it.ID == t.TaskID || it.Name == t.Name+":streaming") {
				if !it.Verified {
					writeErr(w, http.StatusConflict, cmp.Or(it.Error, fmt.Sprintf("streaming work report verification failed for task %q", taskName)))
					return
				}
				sealedDigest = it.Head
				break
			}
		}
		if sealedDigest == "" {
			writeErr(w, http.StatusNotFound, fmt.Sprintf("verified streaming report not found for task %q", taskName))
			return
		}
		expectedPayload := nex.CheckpointPayload{
			Domain: nex.CheckpointGoal,
			Entries: []nex.StateRootEntry{{
				Domain:   nex.CheckpointGoal,
				ObjectID: nex.AnchorObjectID(nex.CheckpointGoal, t.TaskID),
				Head:     sealedDigest,
			}},
		}
		if !hasPayload {
			cp.Payload = expectedPayload
		} else {
			wantHash, _, wErr := nex.ComputeCheckpointPayloadHash(expectedPayload)
			gotHash, _, gErr := nex.ComputeCheckpointPayloadHash(cp.Payload)
			if wErr != nil || gErr != nil || wantHash != gotHash {
				writeErr(w, http.StatusConflict, nex.ErrCheckpointMismatch.Error())
				return
			}
		}
		resp, status, err := s.applyOrVerifyCommittedCheckpoint(ac, cp)
		if err != nil {
			writeErr(w, status, err.Error())
			return
		}
		writeJSON(w, status, resp)

	case "protocol_v3":
		taskName := strings.TrimSpace(req.TaskName)
		if taskName == "" {
			writeErr(w, http.StatusBadRequest, "task_name is required for kind=protocol_v3")
			return
		}
		t := ac.snap.Tasks[taskName]
		if t == nil {
			writeErr(w, http.StatusNotFound, fmt.Sprintf("task %q not found", taskName))
			return
		}
		proofRep, err := ac.swarms.VerifySwarmWithV3(ac.swarmID, false, false)
		if err != nil {
			writeErr(w, statusForAuthorityErr(err), err.Error())
			return
		}
		protoVerified := false
		for _, it := range proofRep.Items {
			if it.Kind == "protocol_v3_transcript" && (t.ProtocolID == "" || it.ID == t.ProtocolID) {
				if !it.Verified {
					writeErr(w, http.StatusConflict, cmp.Or(it.Error, "protocol_v3 transcript verification failed"))
					return
				}
				protoVerified = true
				break
			}
		}
		if !protoVerified {
			writeErr(w, http.StatusNotFound, fmt.Sprintf("verified protocol_v3 transcript not found for task %q", taskName))
			return
		}
		if !hasPayload {
			writeErr(w, http.StatusBadRequest, "checkpoint payload is required for kind=protocol_v3")
			return
		}
		if cp.Payload.Domain != nex.CheckpointProtocol || len(cp.Payload.Entries) != 1 ||
			(t.ProtocolID != "" && cp.Payload.Entries[0].ObjectID != nex.AnchorObjectID(nex.CheckpointProtocol, t.ProtocolID)) {
			writeErr(w, http.StatusConflict, nex.ErrCheckpointMismatch.Error())
			return
		}
		resp, status, err := s.applyOrVerifyCommittedCheckpoint(ac, cp)
		if err != nil {
			writeErr(w, status, err.Error())
			return
		}
		writeJSON(w, status, resp)

	case "threshold_accord":
		gateID := strings.TrimSpace(req.GateID)
		if gateID == "" {
			writeErr(w, http.StatusBadRequest, "gate_id is required for kind=threshold_accord")
			return
		}
		acc := ac.snap.Accords[gateID]
		if acc == nil {
			writeErr(w, http.StatusNotFound, fmt.Sprintf("accord %q not found", gateID))
			return
		}
		bundle, err := ac.swarms.ExportSwarmProofsWithV3(swarm.V3ExportProofsRequest{
			ExportProofsRequest:     swarm.ExportProofsRequest{SwarmID: ac.swarmID},
			IncludeThresholdAccords: true,
		})
		if err != nil {
			writeErr(w, statusForAuthorityErr(err), err.Error())
			return
		}
		var matched *nex.TwoPhaseThresholdAccordBundle
		for i := range bundle.TwoPhaseThresholdAccords {
			if bundle.TwoPhaseThresholdAccords[i].Accord.Spec.AccordID == acc.AccordID {
				matched = &bundle.TwoPhaseThresholdAccords[i]
				break
			}
		}
		if matched == nil || matched.ThresholdTally == nil {
			writeErr(w, http.StatusNotFound, fmt.Sprintf("threshold accord bundle not found for gate %q", gateID))
			return
		}
		if err := nex.VerifyTwoPhaseThresholdAccord(*matched); err != nil {
			writeErr(w, statusForAuthorityErr(err), err.Error())
			return
		}
		expectedPayload := nex.CheckpointPayload{
			Domain: nex.CheckpointAccord,
			Entries: []nex.StateRootEntry{{
				Domain:   nex.CheckpointAccord,
				ObjectID: nex.AnchorObjectID(nex.CheckpointAccord, matched.Accord.Spec.AccordID),
				Head:     matched.ThresholdTally.TallyDigest,
			}},
			SummaryHash: matched.Accord.Freeze.CommitmentDigest,
		}
		if !hasPayload {
			cp.Payload = expectedPayload
		}
		if cp.Commit.CommitHash == "" {
			writeErr(w, http.StatusBadRequest, "certified checkpoint or epoch_commit is required")
			return
		}
		if err := nex.VerifyAnchoredTwoPhaseThresholdAccord(ac.status.Authorities, *matched, cp); err != nil {
			writeErr(w, statusForAuthorityErr(err), err.Error())
			return
		}
		resp, status, err := s.applyOrVerifyCommittedCheckpoint(ac, cp)
		if err != nil {
			writeErr(w, status, err.Error())
			return
		}
		writeJSON(w, status, resp)

	default:
		writeErr(w, http.StatusBadRequest, "unsupported checkpoint kind (want certified, streaming, protocol_v3, or threshold_accord)")
	}
}
