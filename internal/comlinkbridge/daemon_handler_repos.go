package comlinkbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

// HandleAccordVoteRequest processes an inbound accord_vote_request fail-closed.
func (h *InboundDaemonHandler) HandleAccordVoteRequest(ctx context.Context, meta InboundMessageContext, swarmID, memberName, gateID string, payload json.RawMessage) error {
	if err := h.requireAllowedParent(meta); err != nil {
		return err
	}
	if h.opts.OnInboundAccordVoteRequest != nil {
		return h.opts.OnInboundAccordVoteRequest(ctx, meta, swarmID, memberName, gateID, payload)
	}
	return nil
}

// HandleAccordVoteSubmit forwards an authenticated remote accord_vote_submit
// frame into *swarm.Manager.CastAccordBallot.
func (h *InboundDaemonHandler) HandleAccordVoteSubmit(_ context.Context, _ InboundMessageContext, swarmID, memberName, gateID, optionID, rationale string, payload json.RawMessage) error {
	if h.swarms == nil {
		return nil
	}
	snap, ok := h.swarms.GetSwarm(swarmID)
	if !ok || snap == nil {
		return fmt.Errorf("comlinkbridge: swarm %q not found for accord vote", swarmID)
	}
	mem := snap.Members[normalizeMember(memberName)]
	if mem == nil {
		for k, m := range snap.Members {
			if strings.EqualFold(k, memberName) {
				mem = m
				break
			}
		}
	}
	if mem == nil || mem.ConversationID == "" {
		return fmt.Errorf("comlinkbridge: member @%s not found in swarm %q", memberName, swarmID)
	}
	var extra struct {
		Position        nex.BallotPosition            `json:"position,omitempty"`
		Choices         map[string]nex.BallotPosition `json:"choices,omitempty"`
		VetoOptionID    string                        `json:"veto_option_id,omitempty"`
		VetoEvidenceIDs []string                      `json:"veto_evidence_ids,omitempty"`
		VetoReason      string                        `json:"veto_reason,omitempty"`
	}
	if len(payload) > 0 {
		_ = json.Unmarshal(payload, &extra)
	}
	_, err := h.swarms.CastAccordBallot(swarm.CastBallotRequest{
		SwarmID:         swarmID,
		CallerConvID:    mem.ConversationID,
		GateID:          gateID,
		OptionID:        optionID,
		Position:        extra.Position,
		Choices:         extra.Choices,
		Rationale:       rationale,
		VetoOptionID:    extra.VetoOptionID,
		VetoEvidenceIDs: extra.VetoEvidenceIDs,
		VetoReason:      extra.VetoReason,
	})
	return err
}

// HandleBoardDelta processes an inbound board_delta frame fail-closed.
func (h *InboundDaemonHandler) HandleBoardDelta(ctx context.Context, meta InboundMessageContext, swarmID string, deltaRaw json.RawMessage) error {
	if err := h.requireAllowedParent(meta); err != nil {
		return err
	}
	if h.opts.OnInboundBoardDelta != nil {
		return h.opts.OnInboundBoardDelta(ctx, meta, swarmID, deltaRaw)
	}
	return nil
}

// HandleHostCapacity forwards HostCapacity.TokenUsage deltas from host_hello and
// host_heartbeat pings into swarm.Manager's rootTreeTracker shared budget accounting.
func (h *InboundDaemonHandler) HandleHostCapacity(_ context.Context, peerNumber string, capInfo HostCapacity) {
	if h == nil || h.swarms == nil || len(capInfo.TokenUsage) == 0 {
		return
	}
	h.forwardTokenUsage(peerNumber, "", "", capInfo.TokenUsage)
}

// HandleRemoteTokenUsage forwards HostCapacity.TokenUsage deltas carried on work_report
// frames into swarm.Manager's rootTreeTracker shared budget accounting.
func (h *InboundDaemonHandler) HandleRemoteTokenUsage(_ context.Context, meta InboundMessageContext, swarmID, memberName string, tokenUsage map[string]uint64) {
	if h == nil || h.swarms == nil || len(tokenUsage) == 0 {
		return
	}
	h.forwardTokenUsage(meta.PeerNumber, swarmID, memberName, tokenUsage)
}

func (h *InboundDaemonHandler) forwardTokenUsage(peerNumber, explicitSwarmID, explicitMember string, tokenUsage map[string]uint64) {
	for rawKey, tokens := range tokenUsage {
		if tokens == 0 {
			continue
		}
		key := strings.TrimSpace(rawKey)
		if explicitSwarmID != "" {
			convID := key
			if strings.HasPrefix(key, "comlink:") {
				parts := strings.SplitN(key, ":", 3)
				if len(parts) >= 2 && parts[1] != "" {
					h.swarms.RecordRemoteTokenUsage(parts[1], key, tokens)
					continue
				}
			}
			if convID == "" || convID == "total" || len(h.swarms.MembershipsForConversation(convID)) == 0 {
				if explicitMember != "" {
					convID = "comlink:" + explicitSwarmID + ":" + normalizeMember(explicitMember)
					if key != "" && key != "total" {
						convID += ":" + key
					}
				} else {
					convID = "comlink-peer:" + peerNumber + ":" + nonEmptyString(key, "total")
				}
			}
			h.swarms.RecordRemoteTokenUsage(explicitSwarmID, convID, tokens)
			continue
		}

		// Explicit comlink:<swarmID>:<member> conversation token key.
		if strings.HasPrefix(key, "comlink:") {
			parts := strings.SplitN(key, ":", 3)
			if len(parts) >= 2 && parts[1] != "" {
				h.swarms.RecordRemoteTokenUsage(parts[1], key, tokens)
				continue
			}
		}
		// Existing enrolled conversation ID.
		if mems := h.swarms.MembershipsForConversation(key); len(mems) > 0 {
			for _, cm := range mems {
				h.swarms.RecordRemoteTokenUsage(cm.SwarmID, key, tokens)
			}
			continue
		}
		// Family or aggregate bucket (e.g. "google", "anthropic", "total"): attribute
		// to every active swarm using this peer circuit or outbound remote child.
		targetSwarms := make(map[string]struct{})
		if h.fed != nil {
			for _, sk := range h.fed.PeekCircuitStreams(peerNumber) {
				if sk.SwarmID != "" {
					targetSwarms[sk.SwarmID] = struct{}{}
				}
			}
			for _, rc := range h.fed.ListRemoteChildren() {
				if rc.Direction == "outbound" && rc.ChildPeerNumber == peerNumber && rc.ParentSwarmID != "" {
					targetSwarms[rc.ParentSwarmID] = struct{}{}
				}
			}
		}
		synthConv := "comlink-peer:" + peerNumber + ":" + nonEmptyString(key, "total")
		for sid := range targetSwarms {
			h.swarms.RecordRemoteTokenUsage(sid, synthConv, tokens)
		}
	}
}

// HandleRepoSyncProbe responds to on-demand repo_sync_probe requests with <= 16
// tips for the matching repoFingerprint.
func (h *InboundDaemonHandler) HandleRepoSyncProbe(ctx context.Context, peerNumber, repoFingerprint string) ([]string, error) {
	return h.HandleRepoSyncProbeWithURIs(ctx, peerNumber, repoFingerprint, nil)
}

// HandleRepoSyncBootstrapAllowed reports whether meta is authorized to send a
// cold-bootstrap full seed for repoFingerprint after a probe returned no tips.
func (h *InboundDaemonHandler) HandleRepoSyncBootstrapAllowed(_ context.Context, meta InboundMessageContext, repoFingerprint string) bool {
	wantFP := strings.TrimSpace(repoFingerprint)
	if h == nil || !h.coldBootstrapEnabled() || ValidateRepoFingerprint(wantFP) != nil {
		return false
	}
	if err := h.requireAllowedParent(meta); err != nil {
		return false
	}
	return h.checkColdBootstrapAllowed(meta.PeerNumber, wantFP) == nil
}

// HandleRepoSyncProbeStatus responds to on-demand repo_sync_probe requests with
// validated tips when the repo exists (local checkout or verified managed cache),
// or RepoMissing=true strictly when the repo is absent and the authenticated peer
// is authorized to trigger cold bootstrap for the canonical 64-hex fingerprint.
func (h *InboundDaemonHandler) HandleRepoSyncProbeStatus(ctx context.Context, meta InboundMessageContext, repoFingerprint string, workspaceURIs []string) (RepoSyncProbeResult, error) {
	tips, err := h.HandleRepoSyncProbeWithURIs(ctx, meta.PeerNumber, repoFingerprint, workspaceURIs)
	if err != nil {
		return RepoSyncProbeResult{}, err
	}
	if len(tips) == 0 {
		return RepoSyncProbeResult{RepoMissing: h.HandleRepoSyncBootstrapAllowed(ctx, meta, repoFingerprint)}, nil
	}
	return RepoSyncProbeResult{Tips: tips}, nil
}

// HandleRepoSyncProbeWithURIs responds to on-demand repo_sync_probe requests with
// <= 16 tips for the local git repository strictly matching repoFingerprint.
// Optional workspaceURIs are treated strictly as untrusted path/basename hints and
// never return tips unless ComputeRepoFingerprint matches repoFingerprint.
func (h *InboundDaemonHandler) HandleRepoSyncProbeWithURIs(ctx context.Context, _ string, repoFingerprint string, workspaceURIs []string) ([]string, error) {
	wantFP := strings.TrimSpace(repoFingerprint)
	repoDir := h.resolveRepoDirForProbe(ctx, wantFP, workspaceURIs)
	if repoDir == "" {
		return nil, nil
	}
	fp, tips, err := RepoTips(ctx, repoDir, MaxRepoSyncTipsFromEnv())
	if err != nil {
		return nil, err
	}
	if wantFP != "" && fp != wantFP {
		return nil, fmt.Errorf("repo fingerprint mismatch: got %s want %s", fp, wantFP)
	}
	// If the caller supplied a linked worktree hint sharing wantFP (e.g. a branch worktree whose
	// HEAD differs from the cached primary checkout), prepend its HEAD so reverse deltas stay minimal.
	if wantFP != "" && len(workspaceURIs) > 0 {
		hints := workspaceURIs
		if len(hints) > maxProbeWorkspaceURIs {
			hints = hints[:maxProbeWorkspaceURIs]
		}
		if hintDir, hintFP := resolveLocalGitRepoFromURIsMatchingFP(ctx, hints, wantFP); hintDir != "" && hintDir != repoDir && hintFP == wantFP {
			// Require the exact same git-common-dir so a separate clone sharing the filesystem
			// (e.g. single-host tests or a distinct local copy) can never advertise commits
			// absent from repoDir's object store.
			hintCommon, err1 := resolveGitCommonDir(ctx, hintDir)
			repoCommon, err2 := resolveGitCommonDir(ctx, repoDir)
			if err1 == nil && err2 == nil && hintCommon != "" && hintCommon == repoCommon {
				if hintSHA, hErr := resolveCommitSHA(ctx, hintDir, "HEAD"); hErr == nil && hintSHA != "" && !slices.Contains(tips, hintSHA) {
					capTips := MaxRepoSyncTipsFromEnv()
					tips = append([]string{hintSHA}, tips...)
					if len(tips) > capTips {
						tips = tips[:capTips]
					}
				}
			}
		}
	}
	return tips, nil
}

func (h *InboundDaemonHandler) rememberRepoDir(wantFP, dir string) string {
	wantFP = strings.TrimSpace(wantFP)
	dir = strings.TrimSpace(dir)
	if h == nil || wantFP == "" || dir == "" {
		return dir
	}
	h.mu.Lock()
	if h.repoDirCache == nil {
		h.repoDirCache = make(map[string]string, 8)
	}
	if h.repoDirVerifiedAt == nil {
		h.repoDirVerifiedAt = make(map[string]time.Time, 8)
	}
	if len(h.repoDirCache) >= 128 {
		if _, exists := h.repoDirCache[wantFP]; !exists {
			for k := range h.repoDirCache {
				delete(h.repoDirCache, k)
				delete(h.repoDirVerifiedAt, k)
				break
			}
		}
	}
	h.repoDirCache[wantFP] = dir
	h.repoDirVerifiedAt[wantFP] = time.Now()
	h.mu.Unlock()
	return dir
}

const repoDirCacheVerifyTTL = 15 * time.Second

func (h *InboundDaemonHandler) lookupCachedRepoDir(ctx context.Context, wantFP string) string {
	wantFP = strings.TrimSpace(wantFP)
	if h == nil || wantFP == "" || (ctx != nil && ctx.Err() != nil) {
		return ""
	}
	h.mu.Lock()
	cached := h.repoDirCache[wantFP]
	verifiedAt := h.repoDirVerifiedAt[wantFP]
	h.mu.Unlock()
	if cached == "" {
		return ""
	}
	if !verifiedAt.IsZero() && time.Since(verifiedAt) < repoDirCacheVerifyTTL {
		if _, err := os.Stat(filepath.Join(cached, ".git")); err == nil {
			return cached
		}
		if _, err := os.Stat(filepath.Join(cached, "HEAD")); err == nil {
			return cached
		}
	}
	if dir, fp := resolveLocalGitRepoDir(ctx, cached); dir != "" && fp == wantFP {
		h.mu.Lock()
		if h.repoDirCache[wantFP] == cached {
			if h.repoDirVerifiedAt == nil {
				h.repoDirVerifiedAt = make(map[string]time.Time, 8)
			}
			h.repoDirVerifiedAt[wantFP] = time.Now()
		}
		h.mu.Unlock()
		return dir
	}
	if ctx != nil && ctx.Err() != nil {
		return ""
	}
	h.mu.Lock()
	if h.repoDirCache[wantFP] == cached {
		delete(h.repoDirCache, wantFP)
		delete(h.repoDirVerifiedAt, wantFP)
	}
	h.mu.Unlock()
	return ""
}

func (h *InboundDaemonHandler) resolveRepoDirForProbe(ctx context.Context, wantFP string, workspaceURIs []string) string {
	if h == nil {
		return ""
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return ""
	}
	wantFP = strings.TrimSpace(wantFP)
	// Respect explicit test/host override hook before cache lookup.
	if h.opts.RepoDirForSwarmFn != nil {
		if cand := strings.TrimSpace(h.opts.RepoDirForSwarmFn("", "", "", wantFP)); cand != "" {
			if wantFP == "" {
				return cand
			}
			if dir, fp := resolveLocalGitRepoDir(ctx, cand); dir != "" && fp == wantFP {
				return h.rememberRepoDir(wantFP, dir)
			}
		}
	}
	// Check repoDirCache BEFORE touching swarms or scanning filesystem roots.
	if wantFP != "" {
		if dir := h.lookupCachedRepoDir(ctx, wantFP); dir != "" {
			return dir
		}
	}
	if cand := h.resolveRepoDirForSwarm(ctx, "", "", "", "", &CodeSyncSpec{RepoFingerprint: wantFP}); cand != "" {
		if wantFP == "" {
			return cand
		}
		if dir, fp := resolveLocalGitRepoDir(ctx, cand); dir != "" && fp == wantFP {
			return h.rememberRepoDir(wantFP, dir)
		}
	}
	// Never scan untrusted URI hints or filesystem roots without a pinned fingerprint.
	if wantFP == "" {
		return ""
	}
	if h.swarms != nil {
		if reports, err := h.swarms.ListActiveWorkspaces(ctx); err == nil {
			for _, rep := range reports {
				if rep == nil || strings.TrimSpace(rep.RepoFingerprint) != wantFP {
					continue
				}
				commonDir := strings.TrimSpace(rep.GitCommonDir)
				if commonDir == "" {
					continue
				}
				parent := filepath.Dir(filepath.Clean(commonDir))
				if dir, fp := resolveLocalGitRepoDir(ctx, parent); dir != "" && fp == wantFP {
					return h.rememberRepoDir(wantFP, dir)
				}
			}
		}
	}
	if len(workspaceURIs) > 0 {
		hints := workspaceURIs
		if len(hints) > maxProbeWorkspaceURIs {
			hints = hints[:maxProbeWorkspaceURIs]
		}
		if dir, fp := resolveLocalGitRepoFromURIsMatchingFP(ctx, hints, wantFP); dir != "" && fp == wantFP {
			return h.rememberRepoDir(wantFP, dir)
		}
	}
	if dir := resolveRepoByFingerprintInSearchRoots(ctx, wantFP, workspaceURIs, RepoSearchRootsFromEnv()); dir != "" {
		return h.rememberRepoDir(wantFP, dir)
	}
	if dir := h.lookupManagedBootstrapRepo(ctx, wantFP); dir != "" {
		return h.rememberRepoDir(wantFP, dir)
	}
	return ""
}

func (h *InboundDaemonHandler) resolveRepoDirForSwarm(ctx context.Context, swarmID, parentTaskName, childSwarmID, explicit string, cs *CodeSyncSpec) string {
	if strings.TrimSpace(explicit) != "" {
		return strings.TrimSpace(explicit)
	}
	if h == nil {
		return ""
	}
	wantFP := ""
	if cs != nil {
		wantFP = strings.TrimSpace(cs.RepoFingerprint)
	}
	if h.opts.RepoDirForSwarmFn != nil {
		if dir := strings.TrimSpace(h.opts.RepoDirForSwarmFn(swarmID, parentTaskName, childSwarmID, wantFP)); dir != "" {
			return dir
		}
	}
	if childSwarmID != "" {
		if rec, ok := h.getChildRecord(childSwarmID); ok && rec.CodeSyncRepoDir != "" {
			return rec.CodeSyncRepoDir
		}
	}
	defaultDir := strings.TrimSpace(h.opts.DefaultGitDir)
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return ""
	}
	if wantFP != "" {
		if dir := h.lookupCachedRepoDir(ctx, wantFP); dir != "" {
			return dir
		}
		if defaultDir != "" {
			if dir, fp := resolveLocalGitRepoDir(ctx, defaultDir); dir != "" && fp == wantFP {
				return h.rememberRepoDir(wantFP, defaultDir)
			}
		}
		if h != nil && h.swarms != nil {
			if sid := strings.TrimSpace(swarmID); sid != "" {
				if snap, ok := h.swarms.GetSwarm(sid); ok && snap != nil && len(snap.WorkspaceURIs) > 0 {
					if dir, fp := resolveLocalGitRepoFromURIsMatchingFP(ctx, snap.WorkspaceURIs, wantFP); dir != "" && fp == wantFP {
						return h.rememberRepoDir(wantFP, dir)
					}
				}
			}
			// Fast path: check active workspace reports without deep-cloning swarms.
			if reports, err := h.swarms.ListActiveWorkspaces(ctx); err == nil {
				for _, rep := range reports {
					if rep == nil || strings.TrimSpace(rep.RepoFingerprint) != wantFP {
						continue
					}
					commonDir := strings.TrimSpace(rep.GitCommonDir)
					if commonDir == "" {
						continue
					}
					parent := filepath.Dir(filepath.Clean(commonDir))
					if dir, fp := resolveLocalGitRepoDir(ctx, parent); dir != "" && fp == wantFP {
						return h.rememberRepoDir(wantFP, dir)
					}
				}
			}
			if ctx.Err() != nil {
				return ""
			}
			// Fallback: inspect active swarm summaries first, then recent summaries,
			// deduplicating WorkspaceURIs without deep-cloning all historical swarms at once.
			seenURI := make(map[string]struct{})
			summaries := h.swarms.ListSwarmSummaries()
			checkSwarmID := func(sid string) string {
				snap, ok := h.swarms.GetSwarm(sid)
				if !ok || snap == nil || len(snap.WorkspaceURIs) == 0 {
					return ""
				}
				var unseen []string
				for _, u := range snap.WorkspaceURIs {
					if _, dup := seenURI[u]; dup {
						continue
					}
					seenURI[u] = struct{}{}
					unseen = append(unseen, u)
				}
				if len(unseen) == 0 {
					return ""
				}
				if dir, fp := resolveLocalGitRepoFromURIsMatchingFP(ctx, unseen, wantFP); dir != "" && fp == wantFP {
					return h.rememberRepoDir(wantFP, dir)
				}
				return ""
			}
			for _, sum := range summaries {
				if sum.Status != swarm.SwarmStatusActive {
					continue
				}
				if dir := checkSwarmID(sum.SwarmID); dir != "" {
					return dir
				}
			}
			const maxFallbackInactiveSwarms = 16
			checked := 0
			for _, sum := range summaries {
				if sum.Status == swarm.SwarmStatusActive {
					continue
				}
				if checked >= maxFallbackInactiveSwarms {
					break
				}
				checked++
				if dir := checkSwarmID(sum.SwarmID); dir != "" {
					return dir
				}
			}
		}
		return defaultDir
	}
	if defaultDir != "" {
		return defaultDir
	}
	if h != nil && h.swarms != nil {
		if sid := strings.TrimSpace(swarmID); sid != "" {
			if snap, ok := h.swarms.GetSwarm(sid); ok && snap != nil && len(snap.WorkspaceURIs) > 0 {
				if dir, _ := resolveLocalGitRepoFromURIsMatchingFP(ctx, snap.WorkspaceURIs, ""); dir != "" {
					return dir
				}
			}
		}
	}
	return ""
}

const EnvRemoteWorktreesDir = "NECTERE_REMOTE_WORKTREES_DIR"

// isProtectedAgentConfigPath reports whether dir lies inside a ~/.gemini/ agent
// configuration subtree where Antigravity's hardcoded system protection boundary
// denies read_file/edit_file access for LLM workers and read-only verifiers.
func isProtectedAgentConfigPath(dir string) bool {
	slashed := filepath.ToSlash(filepath.Clean(dir))
	return strings.Contains(slashed, "/.gemini/") || strings.HasSuffix(slashed, "/.gemini")
}

func (h *InboundDaemonHandler) remoteWorktreesBaseDir() string {
	if envDir := strings.TrimSpace(os.Getenv(EnvRemoteWorktreesDir)); envDir != "" {
		return filepath.Clean(envDir)
	}
	dataDir := strings.TrimSpace(h.opts.DataDir)
	if dataDir == "" && h.fed != nil {
		if sp := strings.TrimSpace(h.fed.StatePath()); sp != "" {
			dataDir = filepath.Dir(sp)
		}
	}
	// Production DataDir lives under ~/.gemini/antigravity/sidecar_data/... which trips
	// Antigravity's hardcoded system protection boundary on read_file for read-only
	// remote verifiers. Place production remote worktrees under an isolated
	// owner-only directory in os.TempDir() outside ~/.gemini/ (preserving
	// non-protected custom/test temp DataDirs unchanged).
	if dataDir == "" || isProtectedAgentConfigPath(dataDir) {
		return filepath.Join(os.TempDir(), fmt.Sprintf("nectere-remote-worktrees-%d", os.Getuid()))
	}
	return filepath.Join(dataDir, "remote-worktrees")
}

func (h *InboundDaemonHandler) resolveRepoDir(swarmID, parentTaskName, childSwarmID, explicit string, cs *CodeSyncSpec) string {
	if strings.TrimSpace(explicit) != "" {
		return strings.TrimSpace(explicit)
	}
	fp := ""
	if cs != nil {
		fp = cs.RepoFingerprint
	}
	if h.opts.RepoDirForSwarmFn != nil {
		if dir := strings.TrimSpace(h.opts.RepoDirForSwarmFn(swarmID, parentTaskName, childSwarmID, fp)); dir != "" {
			return dir
		}
	}
	if childSwarmID != "" {
		if rec, ok := h.getChildRecord(childSwarmID); ok && rec.CodeSyncRepoDir != "" {
			return rec.CodeSyncRepoDir
		}
	}
	return strings.TrimSpace(h.opts.DefaultGitDir)
}

func (h *InboundDaemonHandler) applyCodeSyncSpec(ctx context.Context, peerNumber, repoDir, swarmID, taskName string, gen int, cs *CodeSyncSpec) error {
	if cs == nil || cs.Mode == "" || cs.Mode == CodeSyncModeNone {
		return nil
	}
	var bundleBytes []byte
	if cs.TransferID != "" && h.fed != nil {
		kind, _, data, ok := h.fed.TakeCompletedTransfer(peerNumber, cs.TransferID)
		if !ok {
			return fmt.Errorf("missing completed git_bundle transfer %q from peer %.16s", cs.TransferID, peerNumber)
		}
		if kind != "" && kind != ChunkKindGitBundle {
			return fmt.Errorf("transfer %q has kind %q, want %q", cs.TransferID, kind, ChunkKindGitBundle)
		}
		bundleBytes = data
	}
	var packetMesh PacketMeshFetcher
	if h.fed != nil {
		packetMesh = h.fed.PacketMeshFetcher()
	}
	return ApplyCodeSync(ctx, ApplyCodeSyncRequest{
		RepoDir:        repoDir,
		SwarmID:        swarmID,
		TaskName:       taskName,
		Generation:     gen,
		Spec:           *cs,
		BundleBytes:    bundleBytes,
		MaxBundleBytes: h.maxTransferBytes,
		LocalGitRemote: h.gitRemote,
		PacketMesh:     packetMesh,
	})
}

func isHealthyDecisionsRunner(r *decisions.ShadowRunner) bool {
	if r == nil {
		return false
	}
	if strings.TrimSpace(r.TransportName()) == "" {
		return false
	}
	return r.Stats().QueueCap > 0
}

func parseChildDispatchPayload(raw json.RawMessage) (RemoteChildDispatchPayload, swarm.DelegationGrant, error) {
	var env RemoteChildDispatchPayload
	if err := json.Unmarshal(raw, &env); err == nil && env.Grant != nil {
		return env, *env.Grant, nil
	}
	var grant swarm.DelegationGrant
	if err := json.Unmarshal(raw, &grant); err != nil {
		return RemoteChildDispatchPayload{}, swarm.DelegationGrant{}, fmt.Errorf("comlinkbridge: invalid delegation_grant_raw: %w", err)
	}
	return env, grant, nil
}

func parseBlackboardSeedRaw(raw json.RawMessage) ([]swarm.BlackboardEntry, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil, nil
	}
	var entries []swarm.BlackboardEntry
	if err := json.Unmarshal(raw, &entries); err != nil {
		var wrap struct {
			Entries []swarm.BlackboardEntry `json:"entries"`
		}
		if err2 := json.Unmarshal(raw, &wrap); err2 != nil {
			return nil, fmt.Errorf("comlinkbridge: invalid blackboard_seed_raw: %w", err)
		}
		entries = wrap.Entries
	}
	for i := range entries {
		kind := strings.ToLower(strings.TrimSpace(entries[i].Kind))
		if err := swarm.ValidateBlackboardKind(kind); err != nil {
			return nil, fmt.Errorf("comlinkbridge: invalid blackboard seed entry[%d]: %w", i, err)
		}
		entries[i].Kind = kind
		status := strings.ToLower(strings.TrimSpace(entries[i].Status))
		if status == "" {
			status = swarm.BlackboardStatusOpen
		}
		if err := swarm.ValidateBlackboardStatus(status); err != nil {
			return nil, fmt.Errorf("comlinkbridge: invalid blackboard seed entry[%d]: %w", i, err)
		}
		entries[i].Status = status
	}
	return entries, nil
}

func nonEmptyString(a, b string) string {
	if strings.TrimSpace(a) != "" {
		return strings.TrimSpace(a)
	}
	return strings.TrimSpace(b)
}
