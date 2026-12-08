package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/internal/coordinator"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nectere/internal/worktree"
	"github.com/WillBeebe/nexum/v2/nex"
)

const (
	// EnvInboundTimeoutSec configures the default per-task timeout (in seconds) for
	// inbound Comlink task_dispatch and review_request executions (default 20m).
	EnvInboundTimeoutSec = "NECTERE_COMLINK_INBOUND_TIMEOUT_SEC"
	// EnvInboundPolicy configures the host-side fail-closed PermissionPolicy ceiling
	// for inbound Comlink executions ("strict" < "bounded_research" < "yolo").
	EnvInboundPolicy = "NECTERE_COMLINK_INBOUND_POLICY"

	defaultInboundTaskTimeout           = 20 * time.Minute
	defaultInboundWaitPollInterval      = 500 * time.Millisecond
	defaultInboundShutdownCancelTimeout = 5 * time.Second
	defaultInboundReportSendTimeout     = 30 * time.Second
	defaultInboundDedupTTL              = 15 * time.Minute
	maxInboundCompletedDedup            = 4096
	maxReviewAssessmentRunes            = 16000
	defaultWorkerAgentName              = "nexum-worker"
	defaultVerifierAgentName            = "nexum-verifier"
)

type inboundExecKey struct {
	peerNumber string
	swarmID    string
	memberName string
	taskName   string
	generation uint64
	opKind     string
}

func inboundTaskTimeoutFromEnv(explicit time.Duration) time.Duration {
	if explicit > 0 {
		return explicit
	}
	if raw := strings.TrimSpace(os.Getenv(EnvInboundTimeoutSec)); raw != "" {
		if secs, err := strconv.Atoi(raw); err == nil && secs > 0 {
			return time.Duration(secs) * time.Second
		}
	}
	return defaultInboundTaskTimeout
}

func inboundWaitPollInterval(explicit time.Duration) time.Duration {
	if explicit > 0 {
		return explicit
	}
	return defaultInboundWaitPollInterval
}

func isNilLS(ls lsclient.API) bool {
	if ls == nil {
		return true
	}
	rv := reflect.ValueOf(ls)
	switch rv.Kind() {
	case reflect.Ptr, reflect.Interface, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan:
		return rv.IsNil()
	default:
		return false
	}
}

func (h *InboundDaemonHandler) isClosing() bool {
	if h == nil {
		return true
	}
	h.mu.Lock()
	closed := h.closed
	h.mu.Unlock()
	if closed {
		return true
	}
	return h.execCtx != nil && h.execCtx.Err() != nil
}

func (h *InboundDaemonHandler) beginInboundExec(key inboundExecKey) (started bool, err error) {
	now := h.clock().UTC()
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || (h.execCtx != nil && h.execCtx.Err() != nil) {
		return false, errors.New("comlinkbridge: inbound daemon handler is closed")
	}
	if h.inFlightExecs[key] {
		return false, nil
	}
	if doneAt, ok := h.completedExecs[key]; ok {
		if now.Sub(doneAt) <= defaultInboundDedupTTL {
			return false, nil
		}
		delete(h.completedExecs, key)
	}
	h.inFlightExecs[key] = true
	h.execWG.Add(1)
	return true, nil
}

func (h *InboundDaemonHandler) finishInboundExec(key inboundExecKey, recordCompleted bool) {
	now := h.clock().UTC()
	h.mu.Lock()
	delete(h.inFlightExecs, key)
	if recordCompleted && !h.closed && (h.execCtx == nil || h.execCtx.Err() == nil) {
		if h.completedExecs == nil {
			h.completedExecs = make(map[inboundExecKey]time.Time)
		}
		if len(h.completedExecs) >= maxInboundCompletedDedup {
			var oldestKey inboundExecKey
			var oldestAt time.Time
			for k, ts := range h.completedExecs {
				if now.Sub(ts) > defaultInboundDedupTTL {
					delete(h.completedExecs, k)
					continue
				}
				if oldestAt.IsZero() || ts.Before(oldestAt) {
					oldestKey = k
					oldestAt = ts
				}
			}
			if len(h.completedExecs) >= maxInboundCompletedDedup && !oldestAt.IsZero() {
				delete(h.completedExecs, oldestKey)
			}
		}
		h.completedExecs[key] = now
	}
	h.mu.Unlock()
	h.execWG.Done()
}

func (h *InboundDaemonHandler) registerActiveCascade(cascadeID string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || (h.execCtx != nil && h.execCtx.Err() != nil) {
		return false
	}
	h.activeCascades[cascadeID] = struct{}{}
	return true
}

func (h *InboundDaemonHandler) unregisterActiveCascade(cascadeID string) {
	h.mu.Lock()
	delete(h.activeCascades, cascadeID)
	h.mu.Unlock()
}

func (h *InboundDaemonHandler) registerActiveWorktree(repoDir, wtPath string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || (h.execCtx != nil && h.execCtx.Err() != nil) {
		return false
	}
	if h.activeWorktrees == nil {
		h.activeWorktrees = make(map[string]activeRemoteWorktree)
	}
	h.activeWorktrees[wtPath] = activeRemoteWorktree{
		repoDir: repoDir,
		wtPath:  wtPath,
	}
	return true
}

func (h *InboundDaemonHandler) removeActiveWorktree(wtPath string) {
	if h == nil || strings.TrimSpace(wtPath) == "" {
		return
	}
	h.mu.Lock()
	rec, ok := h.activeWorktrees[wtPath]
	if ok {
		delete(h.activeWorktrees, wtPath)
	}
	h.mu.Unlock()
	if ok {
		cleanupRemoteWorktree(rec.repoDir, rec.wtPath)
	}
}

func cleanupRemoteWorktree(repoDir, wtPath string) {
	wtPath = strings.TrimSpace(wtPath)
	if wtPath == "" {
		return
	}
	cleanCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	repoDir = strings.TrimSpace(repoDir)
	if repoDir != "" {
		if unlock, err := lockGitCommonDir(cleanCtx, repoDir); err == nil {
			defer unlock()
		}
		if _, err := runHardenedGit(cleanCtx, repoDir, "worktree", "remove", "--force", "--", wtPath); err != nil {
			_ = os.RemoveAll(wtPath)
			_, _ = runHardenedGit(cleanCtx, repoDir, "worktree", "prune")
		}
	} else {
		_ = os.RemoveAll(wtPath)
	}
	// Best-effort prune of empty <dataDir>/remote-worktrees/<safeSwarm> directory.
	_ = os.Remove(filepath.Dir(wtPath))
}

func (h *InboundDaemonHandler) kickoffRemoteChildCoordinatorAsync(childSwarmID, coordConvID, planModel, prompt, msgID string) {
	if h == nil || isNilLS(h.opts.LS) || strings.TrimSpace(coordConvID) == "" {
		return
	}
	h.mu.Lock()
	if h.closed || (h.execCtx != nil && h.execCtx.Err() != nil) {
		h.mu.Unlock()
		return
	}
	h.execWG.Add(1)
	h.mu.Unlock()

	go func() {
		defer h.execWG.Done()
		sendCtx, cancel := context.WithTimeout(h.execCtx, defaultInboundReportSendTimeout)
		defer cancel()
		if err := h.opts.LS.SendUserCascadeMessage(sendCtx, lsclient.SendMessageParams{
			CascadeID:       coordConvID,
			Prompt:          prompt,
			PlanModel:       planModel,
			ClientMessageID: msgID,
		}); err != nil && !h.isClosing() {
			log.Printf("[comlinkbridge/daemon_handler] auto-boot child coordinator SendUserCascadeMessage failed (child=%s conv=%s): %v",
				childSwarmID, coordConvID, err)
		}
	}()
}

type remoteTaskWorktree struct {
	repoDir string
	repoFP  string
	path    string
	uri     string
	baseSHA string
	gen     int
}

func resolveLocalGitRepoDir(ctx context.Context, rawDir string) (topLevel, repoFP string) {
	localPath := workspaceURIToLocalPath(rawDir)
	if localPath == "" {
		return "", ""
	}
	st, err := os.Stat(localPath)
	if err != nil || !st.IsDir() {
		return "", ""
	}
	top, _, _, _, fp, err := worktree.RepoIdentity(ctx, localPath)
	if err != nil || strings.TrimSpace(top) == "" || strings.TrimSpace(fp) == "" {
		return "", ""
	}
	return filepath.Clean(top), strings.TrimSpace(fp)
}

func resolveLocalGitRepoFromURIsMatchingFP(ctx context.Context, wsURIs []string, wantFP string) (repoDir, repoFP string) {
	wantFP = strings.TrimSpace(wantFP)
	var firstDir, firstFP string
	for _, raw := range wsURIs {
		dir, fp := resolveLocalGitRepoDir(ctx, raw)
		if dir == "" {
			continue
		}
		if wantFP != "" && fp == wantFP {
			return dir, fp
		}
		if firstDir == "" {
			firstDir, firstFP = dir, fp
		}
	}
	if wantFP != "" {
		return "", ""
	}
	return firstDir, firstFP
}

func (h *InboundDaemonHandler) resolveInboundTaskGitRepo(ctx context.Context, op remoteOpMessage) (repoDir, repoFP string) {
	wantFP := ""
	if op.CodeSync != nil {
		wantFP = strings.TrimSpace(op.CodeSync.RepoFingerprint)
	}
	configured := h.resolveRepoDir(op.SwarmID, op.TaskName, "", "", op.CodeSync)
	var cfgDir, cfgFP string
	if configured != "" {
		cfgDir, cfgFP = resolveLocalGitRepoDir(ctx, configured)
	}
	if wantFP != "" {
		if cfgDir != "" && cfgFP == wantFP {
			return cfgDir, cfgFP
		}
		if dir, fp := resolveLocalGitRepoFromURIsMatchingFP(ctx, op.WorkspaceURIs, wantFP); dir != "" {
			return dir, fp
		}
		if swarmDir := h.resolveRepoDirForSwarm(ctx, op.SwarmID, op.TaskName, "", "", op.CodeSync); swarmDir != "" {
			if dir, fp := resolveLocalGitRepoDir(ctx, swarmDir); dir != "" && fp == wantFP {
				return dir, fp
			}
		}
		if probedDir := h.resolveRepoDirForProbe(ctx, wantFP, op.WorkspaceURIs); probedDir != "" {
			if dir, fp := resolveLocalGitRepoDir(ctx, probedDir); dir != "" && fp == wantFP {
				return dir, fp
			}
		}
		if cfgDir != "" {
			return cfgDir, cfgFP
		}
		return resolveLocalGitRepoFromURIsMatchingFP(ctx, op.WorkspaceURIs, "")
	}
	if cfgDir != "" {
		return cfgDir, cfgFP
	}
	return resolveLocalGitRepoFromURIsMatchingFP(ctx, op.WorkspaceURIs, "")
}

func (h *InboundDaemonHandler) createRemoteTaskWorktree(
	ctx context.Context,
	baseRepoDir, baseRepoFP string,
	op remoteOpMessage,
	codeSyncBundle []byte,
) (*remoteTaskWorktree, error) {
	gen := int(op.Generation)
	if gen <= 0 {
		gen = 1
	}
	safeSwarm := sanitizeIDToken(op.SwarmID)
	safeTask := sanitizeIDToken(op.TaskName)
	nonce := generateRandomHex(6)
	wtRoot := filepath.Join(h.remoteWorktreesBaseDir(), safeSwarm, fmt.Sprintf("%s-g%d-%s", safeTask, gen, nonce))

	var baseHeadSHA string
	unlock, err := lockGitCommonDir(ctx, baseRepoDir)
	if err != nil {
		return nil, fmt.Errorf("lock remote repo git dir: %w", err)
	}
	baseHeadSHA, err = resolveCommitSHA(ctx, baseRepoDir, "HEAD")
	if err == nil {
		err = os.MkdirAll(filepath.Dir(wtRoot), 0o700)
	}
	if err == nil {
		_, err = runHardenedGit(ctx, baseRepoDir, "worktree", "add", "--detach", "--", wtRoot, baseHeadSHA)
	}
	unlock()
	if err != nil {
		_ = os.RemoveAll(wtRoot)
		return nil, fmt.Errorf("create isolated detached worktree: %w", err)
	}

	if !h.registerActiveWorktree(baseRepoDir, wtRoot) {
		cleanupRemoteWorktree(baseRepoDir, wtRoot)
		return nil, context.Canceled
	}

	wtBaseSHA := baseHeadSHA
	if op.CodeSync != nil && op.CodeSync.Mode != "" && op.CodeSync.Mode != CodeSyncModeNone {
		if err := ValidateGitSHA(op.CodeSync.CommitSHA); err != nil {
			h.removeActiveWorktree(wtRoot)
			return nil, fmt.Errorf("invalid incoming code_sync commit_sha: %w", err)
		}
		if err := ApplyCodeSync(ctx, ApplyCodeSyncRequest{
			RepoDir:        wtRoot,
			SwarmID:        op.SwarmID,
			TaskName:       op.TaskName,
			Generation:     gen,
			Spec:           *op.CodeSync,
			BundleBytes:    codeSyncBundle,
			TargetBranch:   "",
			MaxBundleBytes: h.maxTransferBytes,
			LocalGitRemote: h.gitRemote,
		}); err != nil {
			h.removeActiveWorktree(wtRoot)
			return nil, fmt.Errorf("apply incoming code_sync into isolated worktree: %w", err)
		}
		if _, err := runHardenedGit(ctx, wtRoot, "checkout", "--detach", op.CodeSync.CommitSHA, "--"); err != nil {
			h.removeActiveWorktree(wtRoot)
			return nil, fmt.Errorf("checkout synced commit %s in isolated worktree: %w", op.CodeSync.CommitSHA, err)
		}
		resolvedHead, err := resolveCommitSHA(ctx, wtRoot, "HEAD")
		if err != nil || resolvedHead != op.CodeSync.CommitSHA {
			h.removeActiveWorktree(wtRoot)
			return nil, fmt.Errorf("verify isolated worktree HEAD=%s (want %s): %v", resolvedHead, op.CodeSync.CommitSHA, err)
		}
		if isoRef, rErr := buildIsolatedBundleFetchRef(op.SwarmID, op.TaskName, gen); rErr == nil && isoRef != "" {
			if uLock, lErr := lockGitCommonDir(ctx, wtRoot); lErr == nil {
				_, _ = runHardenedGit(ctx, wtRoot, "update-ref", "-d", "--", isoRef)
				uLock()
			}
		}
		wtBaseSHA = op.CodeSync.CommitSHA
	}

	absWT := wtRoot
	if abs, aErr := filepath.Abs(wtRoot); aErr == nil {
		absWT = filepath.Clean(abs)
	}
	return &remoteTaskWorktree{
		repoDir: baseRepoDir,
		repoFP:  baseRepoFP,
		path:    wtRoot,
		uri:     "file://" + absWT,
		baseSHA: wtBaseSHA,
		gen:     gen,
	}, nil
}

func (h *InboundDaemonHandler) captureRemoteTaskReverseCodeSync(
	ctx context.Context,
	meta InboundMessageContext,
	op remoteOpMessage,
	wt *remoteTaskWorktree,
) (*PreparedCodeSync, error) {
	if wt == nil || strings.TrimSpace(wt.path) == "" {
		return nil, nil
	}
	dirty, err := IsWorktreeDirty(ctx, wt.path)
	if err != nil {
		return nil, fmt.Errorf("inspect isolated worktree dirty state: %w", err)
	}
	headSHA, err := resolveCommitSHA(ctx, wt.path, "HEAD")
	if err != nil {
		return nil, fmt.Errorf("resolve isolated worktree HEAD: %w", err)
	}
	if !dirty && headSHA == wt.baseSHA {
		return nil, nil
	}

	maxTips := MaxRepoSyncTipsFromEnv()
	seenTips := make(map[string]struct{}, maxTips)
	peerTips := make([]string, 0, maxTips)
	addTip := func(sha string) {
		sha = strings.TrimSpace(sha)
		if sha == "" || len(peerTips) >= maxTips || ValidateGitSHA(sha) != nil {
			return
		}
		if _, dup := seenTips[sha]; dup {
			return
		}
		seenTips[sha] = struct{}{}
		peerTips = append(peerTips, sha)
	}
	if h.fed != nil && wt.repoFP != "" && strings.TrimSpace(meta.PeerNumber) != "" {
		probeCtx, probeCancel := context.WithTimeout(ctx, 5*time.Second)
		probedTips, probeErr := h.fed.ProbeRepoHeadsWithURIs(probeCtx, meta.PeerNumber, wt.repoFP, op.WorkspaceURIs)
		probeCancel()
		if probeErr == nil {
			for _, tip := range probedTips {
				addTip(tip)
			}
		}
	}
	if op.CodeSync != nil {
		addTip(op.CodeSync.CommitSHA)
		addTip(op.CodeSync.BaseSHA)
	}
	addTip(wt.baseSHA)

	peerSupportsGitRef := false
	if h.fed != nil && strings.TrimSpace(meta.PeerNumber) != "" {
		if capInfo, ok := h.fed.PeerCapacity(meta.PeerNumber); ok {
			peerSupportsGitRef = capInfo.SupportsGitRefRemote
		}
	}

	checkpointMsg := fmt.Sprintf("nectere: remote worker %s/%s/g%d", op.SwarmID, op.TaskName, wt.gen)
	prepReq := PrepareCodeSyncRequest{
		Mode:                     CodeSyncModeGitBundle,
		RepoDir:                  wt.path,
		SwarmID:                  op.SwarmID,
		TaskName:                 op.TaskName,
		Generation:               wt.gen,
		Direction:                CodeSyncDirectionOut,
		PeerTips:                 peerTips,
		AutoCheckpoint:           true,
		CheckpointMessage:        checkpointMsg,
		MaxBundleBytes:           h.maxTransferBytes,
		LocalGitRemote:           h.gitRemote,
		PeerSupportsGitRefRemote: peerSupportsGitRef,
	}
	prepared, err := PrepareCodeSync(ctx, prepReq)
	if err != nil && dirty {
		// In minimal/CI environments without global git user.name/user.email, commit
		// the isolated worktree checkpoint with an explicit fallback identity (never
		// modifying base repo config) and retry PrepareCodeSync.
		if stillDirty, dErr := IsWorktreeDirty(ctx, wt.path); dErr == nil && stillDirty {
			var cErr error
			if uLock, lErr := lockGitCommonDir(ctx, wt.path); lErr == nil {
				_, _ = runHardenedGit(ctx, wt.path, "add", "-A", "--", ".")
				_, cErr = runHardenedGit(ctx, wt.path,
					"-c", "user.name=Nectere Remote Worker",
					"-c", "user.email=nectere-remote@localhost",
					"commit", "--no-verify", "-m", checkpointMsg, "--")
				uLock()
			} else {
				cErr = lErr
			}
			if cErr == nil {
				prepared, err = PrepareCodeSync(ctx, prepReq)
			}
		}
	}
	if err != nil {
		return nil, err
	}
	return prepared, nil
}

func appendCodeSyncSummaryLine(summary, swarmID, taskName string, gen int, spec CodeSyncSpec) string {
	stagingRef := strings.TrimSpace(spec.RefName)
	if stagingRef == "" {
		if ref, err := BuildDisjointRefName(swarmID, taskName, gen, CodeSyncDirectionOut); err == nil {
			stagingRef = ref
		}
	}
	if stagingRef == "" {
		return summary
	}
	shortSHA := strings.TrimSpace(spec.CommitSHA)
	if len(shortSHA) > 12 {
		shortSHA = shortSHA[:12]
	}
	refLine := fmt.Sprintf("[code_sync: %s @ %s (%s)]", stagingRef, shortSHA, spec.Mode)
	trimmed := strings.TrimSpace(summary)
	if trimmed == "" {
		return refLine
	}
	return trimmed + "\n" + refLine
}

func (h *InboundDaemonHandler) dispatchInboundTaskAsync(meta InboundMessageContext, op remoteOpMessage) error {
	key := inboundExecKey{
		peerNumber: meta.PeerNumber,
		swarmID:    strings.TrimSpace(op.SwarmID),
		memberName: normalizeMember(op.MemberName),
		taskName:   strings.TrimSpace(op.TaskName),
		generation: op.Generation,
		opKind:     OpTaskDispatch,
	}
	started, err := h.beginInboundExec(key)
	if err != nil {
		return err
	}
	if !started {
		if op.CodeSync != nil && op.CodeSync.TransferID != "" && h.fed != nil {
			_, _, _, _ = h.fed.TakeCompletedTransfer(meta.PeerNumber, op.CodeSync.TransferID)
		}
		log.Printf("[comlinkbridge/inbound_runner] deduplicated task_dispatch (peer=%.16s swarm=%s member=%s task=%s gen=%d)",
			key.peerNumber, key.swarmID, key.memberName, key.taskName, key.generation)
		return nil
	}
	// Consume any incoming git_bundle transfer synchronously so it cannot be evicted
	// while queued on execSem before executeInboundTask runs.
	var codeSyncBundle []byte
	var codeSyncPreloadErr error
	if op.CodeSync != nil && op.CodeSync.TransferID != "" && h.fed != nil {
		if op.ReadOnly || op.CodeSync.Mode == "" || op.CodeSync.Mode == CodeSyncModeNone {
			_, _, _, _ = h.fed.TakeCompletedTransfer(meta.PeerNumber, op.CodeSync.TransferID)
		} else {
			kind, _, data, ok := h.fed.TakeCompletedTransfer(meta.PeerNumber, op.CodeSync.TransferID)
			if !ok {
				codeSyncPreloadErr = fmt.Errorf("missing completed git_bundle transfer %q from peer %.16s", op.CodeSync.TransferID, meta.PeerNumber)
			} else if kind != "" && kind != ChunkKindGitBundle {
				codeSyncPreloadErr = fmt.Errorf("transfer %q has kind %q, want %q", op.CodeSync.TransferID, kind, ChunkKindGitBundle)
			} else {
				codeSyncBundle = data
			}
		}
	}
	go func() {
		recordDone := false
		defer func() {
			h.finishInboundExec(key, recordDone)
		}()
		recordDone = h.executeInboundTask(meta, op, codeSyncBundle, codeSyncPreloadErr)
	}()
	return nil
}

func (h *InboundDaemonHandler) dispatchInboundReviewAsync(meta InboundMessageContext, op remoteOpMessage) error {
	key := inboundExecKey{
		peerNumber: meta.PeerNumber,
		swarmID:    strings.TrimSpace(op.SwarmID),
		memberName: normalizeMember(op.MemberName),
		taskName:   strings.TrimSpace(op.TaskName),
		generation: op.Generation,
		opKind:     OpReviewRequest,
	}
	started, err := h.beginInboundExec(key)
	if err != nil {
		return err
	}
	if !started {
		log.Printf("[comlinkbridge/inbound_runner] deduplicated review_request (peer=%.16s swarm=%s member=%s task=%s gen=%d)",
			key.peerNumber, key.swarmID, key.memberName, key.taskName, key.generation)
		return nil
	}
	go func() {
		recordDone := false
		defer func() {
			h.finishInboundExec(key, recordDone)
		}()
		recordDone = h.executeInboundReview(meta, op)
	}()
	return nil
}

func (h *InboundDaemonHandler) executeInboundTask(meta InboundMessageContext, op remoteOpMessage, codeSyncBundle []byte, codeSyncPreloadErr error) bool {
	select {
	case h.execSem <- struct{}{}:
		defer func() { <-h.execSem }()
	case <-h.execCtx.Done():
		return false
	}

	runCtx, cancel := context.WithTimeout(h.execCtx, h.taskTimeout)
	defer cancel()

	resolved := resolveInboundModel(runCtx, h.opts.LS, op, false)
	att := buildInboundAttestation(op, resolved)
	effectivePolicy := clampInboundPermissionPolicy(op.PermissionPolicy, h.opts.PermissionPolicy, op.ReadOnly, false)
	fallbackDir := h.resolveRepoDir(op.SwarmID, op.TaskName, "", "", op.CodeSync)
	wsURIs := filterLocalWorkspaceURIs(op.WorkspaceURIs, fallbackDir)

	agentName := nonEmptyString(op.Agent, defaultWorkerAgentName)
	memberNorm := normalizeMember(op.MemberName)

	sendFailure := func(reason string, tokenUsage map[string]uint64) {
		if h.isClosing() || h.fed == nil {
			return
		}
		sendCtx, sendCancel := context.WithTimeout(h.execCtx, defaultInboundReportSendTimeout)
		defer sendCancel()
		summary := firstLineSummary(reason, 240)
		if err := h.fed.SendWorkReport(sendCtx, meta.PeerNumber, WorkReportRequest{
			SwarmID:     op.SwarmID,
			MemberName:  op.MemberName,
			TaskName:    op.TaskName,
			Generation:  op.Generation,
			Content:     reason,
			Summary:     summary,
			Outcome:     nex.WorkFailedSafely,
			Attestation: att,
			TokenUsage:  tokenUsage,
		}); err != nil {
			log.Printf("[comlinkbridge/inbound_runner] SendWorkReport(failed_safely swarm=%s member=%s task=%s): %v",
				op.SwarmID, memberNorm, op.TaskName, err)
		}
	}

	var taskWT *remoteTaskWorktree
	if !op.ReadOnly {
		hasIncomingCS := op.CodeSync != nil && op.CodeSync.Mode != "" && op.CodeSync.Mode != CodeSyncModeNone
		baseRepoDir, baseRepoFP := h.resolveInboundTaskGitRepo(runCtx, op)
		if baseRepoDir != "" {
			if codeSyncPreloadErr != nil {
				log.Printf("[comlinkbridge/inbound_runner] worker code_sync transfer error (swarm=%s member=%s task=%s): %v",
					op.SwarmID, memberNorm, op.TaskName, codeSyncPreloadErr)
				sendFailure(fmt.Sprintf("remote worker code_sync transfer failed: %v", codeSyncPreloadErr), nil)
				return true
			}
			if hasIncomingCS && strings.TrimSpace(op.CodeSync.RepoFingerprint) != "" && baseRepoFP != "" && strings.TrimSpace(op.CodeSync.RepoFingerprint) != baseRepoFP {
				reason := fmt.Sprintf("remote worker code_sync repo fingerprint mismatch: local=%s incoming=%s", baseRepoFP, op.CodeSync.RepoFingerprint)
				log.Printf("[comlinkbridge/inbound_runner] %s (swarm=%s member=%s task=%s)", reason, op.SwarmID, memberNorm, op.TaskName)
				sendFailure(reason, nil)
				return true
			}
			wt, wtErr := h.createRemoteTaskWorktree(runCtx, baseRepoDir, baseRepoFP, op, codeSyncBundle)
			if wtErr != nil {
				if h.isClosing() {
					return false
				}
				log.Printf("[comlinkbridge/inbound_runner] isolated worktree setup failed (swarm=%s member=%s task=%s): %v",
					op.SwarmID, memberNorm, op.TaskName, wtErr)
				sendFailure(fmt.Sprintf("remote worker isolated git worktree setup failed: %v", wtErr), nil)
				return true
			}
			taskWT = wt
			defer h.removeActiveWorktree(taskWT.path)
			wsURIs = []string{taskWT.uri}
		} else if hasIncomingCS {
			reason := "remote worker task carried code_sync but no matching local git repository was found on worker host"
			log.Printf("[comlinkbridge/inbound_runner] %s (swarm=%s member=%s task=%s)", reason, op.SwarmID, memberNorm, op.TaskName)
			sendFailure(reason, nil)
			return true
		}
	}

	cascadeID, err := h.opts.LS.StartCascade(runCtx, lsclient.StartCascadeParams{
		AgentName:      agentName,
		RequestedModel: resolved.Enum,
		WorkspaceURIs:  wsURIs,
		Tags: []string{
			"nectere",
			"comlink-remote-worker",
			"swarm:" + op.SwarmID,
			"member:" + memberNorm,
			"task:" + op.TaskName,
		},
		Title: fmt.Sprintf("[Nectere Remote @%s] %s", memberNorm, truncateRunes(op.TaskName, 48)),
	})
	if err != nil {
		if h.isClosing() {
			return false
		}
		log.Printf("[comlinkbridge/inbound_runner] worker StartCascade failed (swarm=%s member=%s task=%s): %v",
			op.SwarmID, memberNorm, op.TaskName, err)
		sendFailure(fmt.Sprintf("remote worker StartCascade failed: %v", err), nil)
		return true
	}

	if !h.registerActiveCascade(cascadeID) {
		cancelCascadeBounded(h.opts.LS, cascadeID)
		return false
	}
	defer h.unregisterActiveCascade(cascadeID)

	prompt := buildInboundWorkerPrompt(op, effectivePolicy)
	msgID := fmt.Sprintf("comlink-in-%s-%s-%s-g%d-task",
		sanitizeIDToken(op.SwarmID), sanitizeIDToken(memberNorm), sanitizeIDToken(op.TaskName), op.Generation)
	if err := h.opts.LS.SendUserCascadeMessage(runCtx, lsclient.SendMessageParams{
		CascadeID:       cascadeID,
		Prompt:          prompt,
		PlanModel:       resolved.Enum,
		ClientMessageID: msgID,
	}); err != nil {
		if h.isClosing() {
			return false
		}
		log.Printf("[comlinkbridge/inbound_runner] worker SendUserCascadeMessage failed (swarm=%s member=%s task=%s cascade=%s): %v",
			op.SwarmID, memberNorm, op.TaskName, cascadeID, err)
		sendFailure(fmt.Sprintf("remote worker SendUserCascadeMessage failed: %v", err), collectCascadeTokenUsage(h.execCtx, h.opts.LS, cascadeID))
		return true
	}

	snap, waitErr := h.driveInboundCascade(runCtx, cascadeID, effectivePolicy)
	if waitErr != nil {
		if h.isClosing() {
			return false
		}
		if errors.Is(waitErr, context.DeadlineExceeded) || errors.Is(runCtx.Err(), context.DeadlineExceeded) {
			cancelCascadeBounded(h.opts.LS, cascadeID)
		}
		tokenUsage := collectCascadeTokenUsage(h.execCtx, h.opts.LS, cascadeID)
		log.Printf("[comlinkbridge/inbound_runner] worker execution failed (swarm=%s member=%s task=%s cascade=%s): %v",
			op.SwarmID, memberNorm, op.TaskName, cascadeID, waitErr)
		sendFailure(fmt.Sprintf("remote worker execution failed: %v", waitErr), tokenUsage)
		return true
	}

	if h.isClosing() {
		return false
	}

	tokenUsage := collectCascadeTokenUsage(h.execCtx, h.opts.LS, cascadeID)
	lastReply := ""
	lastError := ""
	if snap != nil {
		lastReply = strings.TrimSpace(snap.LastReply)
		lastError = strings.TrimSpace(snap.LastError)
	}
	if lastReply == "" {
		reason := "remote worker completed with empty reply"
		if lastError != "" {
			reason = fmt.Sprintf("remote worker executor error: %s", lastError)
		}
		sendFailure(reason, tokenUsage)
		return true
	}

	content, summary, outcome := parseWorkerReportReply(lastReply)
	slot := ""
	if outcome == nex.WorkCompleted && len(op.Outputs) > 0 {
		slot = strings.TrimSpace(op.Outputs[0])
	}

	var preparedCS *PreparedCodeSync
	if taskWT != nil && (outcome == nex.WorkCompleted || outcome == nex.WorkAttempted) {
		syncCtx, syncCancel := context.WithTimeout(h.execCtx, defaultInboundReportSendTimeout)
		cs, syncErr := h.captureRemoteTaskReverseCodeSync(syncCtx, meta, op, taskWT)
		syncCancel()
		if syncErr != nil {
			if h.isClosing() {
				return false
			}
			log.Printf("[comlinkbridge/inbound_runner] reverse code_sync failed (swarm=%s member=%s task=%s): %v",
				op.SwarmID, memberNorm, op.TaskName, syncErr)
			sendFailure(fmt.Sprintf("remote worker reverse code_sync failed: %v", syncErr), tokenUsage)
			return true
		}
		if cs != nil && cs.Spec.Mode != "" && cs.Spec.Mode != CodeSyncModeNone {
			preparedCS = cs
			summary = appendCodeSyncSummaryLine(summary, op.SwarmID, op.TaskName, taskWT.gen, cs.Spec)
		}
	}

	if h.fed != nil {
		sendCtx, sendCancel := context.WithTimeout(h.execCtx, defaultInboundReportSendTimeout)
		defer sendCancel()
		if err := h.fed.SendWorkReport(sendCtx, meta.PeerNumber, WorkReportRequest{
			SwarmID:     op.SwarmID,
			MemberName:  op.MemberName,
			TaskName:    op.TaskName,
			Generation:  op.Generation,
			Slot:        slot,
			Content:     content,
			Summary:     summary,
			Outcome:     outcome,
			Attestation: att,
			TokenUsage:  tokenUsage,
			CodeSync:    preparedCS,
		}); err != nil {
			log.Printf("[comlinkbridge/inbound_runner] SendWorkReport(swarm=%s member=%s task=%s): %v",
				op.SwarmID, memberNorm, op.TaskName, err)
		}
	}
	return true
}

func (h *InboundDaemonHandler) executeInboundReview(meta InboundMessageContext, op remoteOpMessage) bool {
	select {
	case h.execSem <- struct{}{}:
		defer func() { <-h.execSem }()
	case <-h.execCtx.Done():
		return false
	}

	runCtx, cancel := context.WithTimeout(h.execCtx, h.taskTimeout)
	defer cancel()

	resolved := resolveInboundModel(runCtx, h.opts.LS, op, true)
	att := buildInboundAttestation(op, resolved)
	// Verifiers are ALWAYS clamped <= bounded_research (read-only), even if op or host allows yolo.
	effectivePolicy := clampInboundPermissionPolicy(op.PermissionPolicy, h.opts.PermissionPolicy, true, true)
	fallbackDir := h.resolveRepoDir(op.SwarmID, op.TaskName, "", "", op.CodeSync)
	wsURIs := filterLocalWorkspaceURIs(op.WorkspaceURIs, fallbackDir)

	agentName := nonEmptyString(op.Agent, defaultVerifierAgentName)
	memberNorm := normalizeMember(op.MemberName)

	sendReview := func(dissent bool, assessment string) {
		if h.isClosing() || h.fed == nil {
			return
		}
		assessment = strings.TrimSpace(assessment)
		if assessment == "" {
			if dissent {
				assessment = "fail-closed dissent: remote verifier provided no assessment"
			} else {
				assessment = "Approved by remote verifier."
			}
		}
		assessment = truncateRunes(assessment, maxReviewAssessmentRunes)
		sendCtx, sendCancel := context.WithTimeout(h.execCtx, defaultInboundReportSendTimeout)
		defer sendCancel()
		if err := h.fed.SendWitnessReview(sendCtx, meta.PeerNumber, WitnessReviewRequest{
			SwarmID:     op.SwarmID,
			MemberName:  op.MemberName,
			TaskName:    op.TaskName,
			Dissent:     dissent,
			Assessment:  assessment,
			Attestation: att,
		}); err != nil {
			log.Printf("[comlinkbridge/inbound_runner] SendWitnessReview(swarm=%s member=%s task=%s): %v",
				op.SwarmID, memberNorm, op.TaskName, err)
		}
	}

	cascadeID, err := h.opts.LS.StartCascade(runCtx, lsclient.StartCascadeParams{
		AgentName:      agentName,
		RequestedModel: resolved.Enum,
		WorkspaceURIs:  wsURIs,
		Tags: []string{
			"nectere",
			"comlink-remote-verifier",
			"swarm:" + op.SwarmID,
			"member:" + memberNorm,
			"task:" + op.TaskName,
		},
		Title: fmt.Sprintf("[Nectere Remote Review @%s] %s", memberNorm, truncateRunes(op.TaskName, 44)),
	})
	if err != nil {
		if h.isClosing() {
			return false
		}
		log.Printf("[comlinkbridge/inbound_runner] verifier StartCascade failed (swarm=%s member=%s task=%s): %v",
			op.SwarmID, memberNorm, op.TaskName, err)
		sendReview(true, fmt.Sprintf("fail-closed dissent: remote verifier StartCascade failed: %v", err))
		return true
	}

	if !h.registerActiveCascade(cascadeID) {
		cancelCascadeBounded(h.opts.LS, cascadeID)
		return false
	}
	defer h.unregisterActiveCascade(cascadeID)

	prompt := buildInboundReviewPrompt(op, effectivePolicy)
	msgID := fmt.Sprintf("comlink-in-%s-%s-%s-g%d-review",
		sanitizeIDToken(op.SwarmID), sanitizeIDToken(memberNorm), sanitizeIDToken(op.TaskName), op.Generation)
	if err := h.opts.LS.SendUserCascadeMessage(runCtx, lsclient.SendMessageParams{
		CascadeID:       cascadeID,
		Prompt:          prompt,
		PlanModel:       resolved.Enum,
		ClientMessageID: msgID,
	}); err != nil {
		if h.isClosing() {
			return false
		}
		log.Printf("[comlinkbridge/inbound_runner] verifier SendUserCascadeMessage failed (swarm=%s member=%s task=%s cascade=%s): %v",
			op.SwarmID, memberNorm, op.TaskName, cascadeID, err)
		sendReview(true, fmt.Sprintf("fail-closed dissent: remote verifier SendUserCascadeMessage failed: %v", err))
		return true
	}

	snap, waitErr := h.driveInboundCascade(runCtx, cascadeID, effectivePolicy)
	if waitErr != nil {
		if h.isClosing() {
			return false
		}
		if errors.Is(waitErr, context.DeadlineExceeded) || errors.Is(runCtx.Err(), context.DeadlineExceeded) {
			cancelCascadeBounded(h.opts.LS, cascadeID)
		}
		log.Printf("[comlinkbridge/inbound_runner] verifier execution failed (swarm=%s member=%s task=%s cascade=%s): %v",
			op.SwarmID, memberNorm, op.TaskName, cascadeID, waitErr)
		sendReview(true, fmt.Sprintf("fail-closed dissent: remote verifier execution failed: %v", waitErr))
		return true
	}

	if h.isClosing() {
		return false
	}

	lastReply := ""
	lastError := ""
	if snap != nil {
		lastReply = strings.TrimSpace(snap.LastReply)
		lastError = strings.TrimSpace(snap.LastError)
	}
	if lastReply == "" && lastError != "" {
		sendReview(true, fmt.Sprintf("fail-closed dissent: remote verifier executor error: %s", lastError))
		return true
	}

	dissent, assessment := parseReviewVerdictReply(lastReply)
	sendReview(dissent, assessment)
	return true
}

// driveInboundCascade drives cascadeID to completion while running a concurrent
// WaitingSteps watcher so permission/question steps NEVER deadlock behind a
// blocking WaitForConversationFullyIdle RPC.
func (h *InboundDaemonHandler) driveInboundCascade(
	runCtx context.Context,
	cascadeID string,
	effectivePolicy string,
) (*lsclient.TrajectorySnapshot, error) {
	pollInterval := h.waitPollInterval
	if pollInterval <= 0 {
		pollInterval = defaultInboundWaitPollInterval
	}

	var handledMu sync.Mutex
	handledSteps := make(map[string]bool)

	handleStep := func(stepCtx context.Context, ws lsclient.WaitingStep) bool {
		convID := nonEmptyString(ws.ConversationID, cascadeID)
		key := fmt.Sprintf("%s:%d", convID, ws.StepIndex)
		handledMu.Lock()
		if handledSteps[key] {
			handledMu.Unlock()
			return false
		}
		handledSteps[key] = true
		handledMu.Unlock()

		switch ws.Kind {
		case "permission":
			dec := coordinator.EvaluatePermission(effectivePolicy, ws)
			if err := h.opts.LS.HandlePermission(stepCtx, convID, ws.TrajectoryID, ws.StepIndex, dec.Allow, dec.Scope, dec.DenyInstruction); err != nil {
				handledMu.Lock()
				delete(handledSteps, key)
				handledMu.Unlock()
				return false
			}
			return true

		case "ask_question":
			answers := buildAutonomousQuestionAnswers(ws.Questions)
			if err := h.opts.LS.HandleAskQuestion(stepCtx, convID, ws.TrajectoryID, ws.StepIndex, answers); err != nil {
				handledMu.Lock()
				delete(handledSteps, key)
				handledMu.Unlock()
				return false
			}
			return true

		default:
			return false
		}
	}

	pollOnce := func(watchCtx context.Context) int {
		if watchCtx.Err() != nil {
			return 0
		}
		handled := 0
		foundSelf := false
		summaries, err := h.opts.LS.GetAllCascadeTrajectories(watchCtx)
		if err == nil {
			for cid, sum := range summaries {
				if cid == cascadeID {
					foundSelf = true
				}
				if cid != cascadeID && sum.ParentConversationID != cascadeID && sum.RootConversationID != cascadeID {
					continue
				}
				for _, ws := range sum.WaitingSteps {
					if ws.ConversationID == "" {
						ws.ConversationID = cid
					}
					if ws.TrajectoryID == "" {
						ws.TrajectoryID = sum.TrajectoryID
					}
					if handleStep(watchCtx, ws) {
						handled++
					}
				}
			}
		}
		if err != nil || !foundSelf {
			if snap, sErr := h.opts.LS.GetCascadeTrajectory(watchCtx, cascadeID); sErr == nil && snap != nil {
				for _, ws := range snap.WaitingSteps {
					if ws.ConversationID == "" {
						ws.ConversationID = cascadeID
					}
					if ws.TrajectoryID == "" {
						ws.TrajectoryID = snap.TrajectoryID
					}
					if handleStep(watchCtx, ws) {
						handled++
					}
				}
			}
		}
		return handled
	}

	for {
		if runCtx.Err() != nil {
			return nil, runCtx.Err()
		}
		watchCtx, stopWatch := context.WithCancel(runCtx)
		watchDone := make(chan struct{})
		go func() {
			defer close(watchDone)
			ticker := time.NewTicker(pollInterval)
			defer ticker.Stop()
			pollOnce(watchCtx)
			for {
				select {
				case <-watchCtx.Done():
					return
				case <-ticker.C:
					pollOnce(watchCtx)
				}
			}
		}()

		timedOut, waitErr := h.opts.LS.WaitForConversationFullyIdle(runCtx, cascadeID, true)
		stopWatch()
		<-watchDone

		if waitErr != nil {
			return nil, waitErr
		}

		snap, err := h.opts.LS.GetCascadeTrajectory(runCtx, cascadeID)
		if err != nil {
			return nil, err
		}

		// Handle any residual waiting steps (e.g., if a non-blocking mock returned early).
		handledNew := 0
		if snap != nil && len(snap.WaitingSteps) > 0 {
			for _, ws := range snap.WaitingSteps {
				if ws.ConversationID == "" {
					ws.ConversationID = cascadeID
				}
				if ws.TrajectoryID == "" {
					ws.TrajectoryID = snap.TrajectoryID
				}
				if handleStep(runCtx, ws) {
					handledNew++
				}
			}
			if handledNew > 0 {
				continue
			}
		}

		if timedOut && snap != nil && isRunningCascadeStatus(snap.Status) && runCtx.Err() == nil {
			timer := time.NewTimer(pollInterval)
			select {
			case <-timer.C:
			case <-runCtx.Done():
				timer.Stop()
				return nil, runCtx.Err()
			}
			continue
		}
		return snap, nil
	}
}

func isRunningCascadeStatus(status string) bool {
	up := strings.ToUpper(strings.TrimSpace(status))
	return strings.Contains(up, "RUNNING") || strings.Contains(up, "WAITING")
}

func buildAutonomousQuestionAnswers(questions []lsclient.AskQuestionEntry) []lsclient.AskQuestionEntry {
	out := make([]lsclient.AskQuestionEntry, len(questions))
	for i, q := range questions {
		ans := q
		if len(q.Options) > 0 {
			chosenID := q.Options[0].ID
			for _, opt := range q.Options {
				if strings.Contains(strings.ToLower(opt.Text), "recommended") {
					chosenID = opt.ID
					break
				}
			}
			if chosenID == "" {
				chosenID = q.Options[0].Text
			}
			ans.SelectedOptionIDs = []string{chosenID}
		} else {
			ans.WriteInResponse = "Proceed autonomously with the most pragmatic, goal-aligned approach without waiting for confirmation."
		}
		out[i] = ans
	}
	return out
}

func cancelCascadeBounded(ls lsclient.API, cascadeID string) {
	if isNilLS(ls) || strings.TrimSpace(cascadeID) == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), defaultInboundShutdownCancelTimeout)
	defer cancel()
	_ = ls.CancelCascadeInvocation(ctx, cascadeID, true)
}

func cancelCascadesBounded(ls lsclient.API, cascadeIDs []string) {
	if isNilLS(ls) || len(cascadeIDs) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), defaultInboundShutdownCancelTimeout)
	defer cancel()
	var wg sync.WaitGroup
	for _, cid := range cascadeIDs {
		cid = strings.TrimSpace(cid)
		if cid == "" {
			continue
		}
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			_ = ls.CancelCascadeInvocation(ctx, id, true)
		}(cid)
	}
	wg.Wait()
}

// resolveInboundModel resolves the model in strict priority order:
// ModelRequested -> ModelEnum -> ModelLabel -> default.
func resolveInboundModel(ctx context.Context, ls lsclient.API, op remoteOpMessage, isVerifier bool) lsclient.ResolvedModel {
	candidates := []string{
		strings.TrimSpace(op.ModelRequested),
		strings.TrimSpace(op.ModelEnum),
		strings.TrimSpace(op.ModelLabel),
	}
	hasExplicit := false
	for _, cand := range candidates {
		if cand == "" {
			continue
		}
		hasExplicit = true
		if !isNilLS(ls) {
			if res, err := ls.ResolveModel(ctx, cand); err == nil && (strings.TrimSpace(res.Enum) != "" || strings.TrimSpace(res.Label) != "") {
				if strings.TrimSpace(res.Enum) == "" {
					res.Enum = strings.TrimSpace(op.ModelEnum)
				}
				if strings.TrimSpace(res.Label) == "" {
					res.Label = strings.TrimSpace(op.ModelLabel)
				}
				return res
			}
		}
	}
	if hasExplicit {
		for _, cand := range candidates {
			if cand == "" {
				continue
			}
			if cEnum, cLabel, _, _, ok := swarm.CanonicalModelSpec(cand); ok {
				return lsclient.ResolvedModel{Enum: cEnum, Label: cLabel}
			}
		}
		return lsclient.ResolvedModel{
			Enum:  strings.TrimSpace(op.ModelEnum),
			Label: nonEmptyString(op.ModelLabel, op.ModelRequested),
		}
	}

	// No explicit model requested: resolve default from live catalog or role default alias.
	if !isNilLS(ls) {
		if models, err := ls.GetModels(ctx); err == nil {
			for _, m := range models {
				if !m.Disabled && m.IsDefault && strings.TrimSpace(m.ModelEnum) != "" {
					return lsclient.ResolvedModel{Enum: m.ModelEnum, Label: m.Label}
				}
			}
		}
		defaultAlias := "neon-high"
		if isVerifier {
			defaultAlias = "hydrogen-high"
		}
		if res, err := ls.ResolveModel(ctx, defaultAlias); err == nil && (strings.TrimSpace(res.Enum) != "" || strings.TrimSpace(res.Label) != "") {
			return res
		}
	}
	return lsclient.ResolvedModel{}
}

func inferInboundProviderFamily(label, enum, requested string) string {
	for _, cand := range []string{enum, label, requested} {
		if _, _, fam, _, ok := swarm.CanonicalModelSpec(cand); ok && fam != "" {
			return fam
		}
	}
	joined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	if joined == "" {
		return ""
	}
	switch {
	case strings.Contains(joined, "claude") ||
		strings.Contains(joined, "opus") ||
		strings.Contains(joined, "fable") ||
		strings.Contains(joined, "sonnet") ||
		strings.Contains(joined, "haiku"):
		return "anthropic"
	case strings.Contains(joined, "gemini") ||
		strings.Contains(joined, "electron") ||
		strings.Contains(joined, "neon") ||
		strings.Contains(joined, "hydrogen") ||
		strings.Contains(joined, "flash") ||
		strings.Contains(joined, "carbon") ||
		strings.Contains(joined, "pro-next") ||
		strings.Contains(joined, "pro next") ||
		strings.Contains(joined, "pro-orchestrator"):
		return "google"
	case strings.Contains(joined, "openai") ||
		strings.Contains(joined, "gpt") ||
		strings.Contains(joined, "o1-") ||
		strings.Contains(joined, "o3-") ||
		strings.Contains(joined, "o4-") ||
		strings.Contains(joined, "codex"):
		return "openai"
	default:
		return "other"
	}
}

func buildInboundAttestation(op remoteOpMessage, resolved lsclient.ResolvedModel) *nex.ExecutionAttestation {
	modelID := nonEmptyString(resolved.Enum,
		nonEmptyString(resolved.Label,
			nonEmptyString(op.ModelEnum,
				nonEmptyString(op.ModelLabel, op.ModelRequested))))
	family := inferInboundProviderFamily(
		nonEmptyString(resolved.Label, op.ModelLabel),
		nonEmptyString(resolved.Enum, op.ModelEnum),
		op.ModelRequested,
	)
	costTier := swarm.NormalizeCostTier(op.CostTier)
	switch costTier {
	case swarm.CostTierTrivial, swarm.CostTierStandard, swarm.CostTierComplex, swarm.CostTierCritical:
	default:
		costTier = ""
	}
	if costTier == "" && (resolved.Label != "" || resolved.Enum != "" || op.ModelRequested != "" || op.ModelLabel != "" || op.ModelEnum != "") {
		rank := swarm.InferModelCostRank(
			nonEmptyString(resolved.Label, op.ModelLabel),
			nonEmptyString(resolved.Enum, op.ModelEnum),
			op.ModelRequested,
		)
		costTier = swarm.CostTierFromRank(rank)
	}
	if family == "" && modelID == "" && costTier == "" {
		return nil
	}
	return &nex.ExecutionAttestation{
		ProviderFamily: truncateRunes(strings.TrimSpace(family), 64),
		ModelID:        truncateRunes(strings.TrimSpace(modelID), 128),
		CostTier:       truncateRunes(strings.TrimSpace(costTier), 32),
	}
}

func permissionPolicyRank(policy string, defaultIfEmpty int) int {
	switch strings.ToLower(strings.TrimSpace(policy)) {
	case "":
		return defaultIfEmpty
	case schema.PermissionPolicyStrict:
		return 0
	case schema.PermissionPolicyBoundedResearch:
		return 1
	case schema.PermissionPolicyYOLO:
		return 2
	default:
		// Unrecognized policy string: fail closed to strict.
		return 0
	}
}

func permissionPolicyFromRank(rank int) string {
	switch {
	case rank <= 0:
		return schema.PermissionPolicyStrict
	case rank == 1:
		return schema.PermissionPolicyBoundedResearch
	default:
		return schema.PermissionPolicyYOLO
	}
}

// clampInboundPermissionPolicy clamps requested against hostPolicy fail-closed:
// strict (0) < bounded_research (1) < yolo (2).
// Unset hostPolicy defaults to bounded_research (blocking destructive shell patterns
// unless the host explicitly opts into NECTERE_COMLINK_INBOUND_POLICY=yolo).
// readOnly tasks and verifiers ALWAYS clamp <= bounded_research.
func clampInboundPermissionPolicy(requested, hostPolicy string, readOnly, isVerifier bool) string {
	reqRank := permissionPolicyRank(requested, 1)
	hostRank := permissionPolicyRank(hostPolicy, 1)
	effective := min(reqRank, hostRank)
	if readOnly || isVerifier {
		if effective > 1 {
			effective = 1
		}
	}
	return permissionPolicyFromRank(effective)
}

func workspaceURIToLocalPath(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if strings.HasPrefix(strings.ToLower(s), "file://") {
		if u, err := url.Parse(s); err == nil && u.Path != "" {
			return u.Path
		}
		return strings.TrimPrefix(s, "file://")
	}
	return s
}

func filterLocalWorkspaceURIs(uris []string, fallbackDir string) []string {
	var out []string
	seen := make(map[string]struct{})
	for _, raw := range uris {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		localPath := workspaceURIToLocalPath(raw)
		if localPath == "" {
			continue
		}
		if _, err := os.Stat(localPath); err != nil {
			continue
		}
		clean := filepath.Clean(localPath)
		if _, dup := seen[clean]; dup {
			continue
		}
		seen[clean] = struct{}{}
		out = append(out, raw)
	}
	if len(out) > 0 {
		return out
	}
	fb := strings.TrimSpace(fallbackDir)
	if fb != "" {
		localPath := workspaceURIToLocalPath(fb)
		if localPath != "" {
			if _, err := os.Stat(localPath); err == nil {
				if strings.HasPrefix(strings.ToLower(fb), "file://") {
					return []string{fb}
				}
				if abs, aErr := filepath.Abs(localPath); aErr == nil {
					return []string{"file://" + filepath.Clean(abs)}
				}
				return []string{"file://" + filepath.Clean(localPath)}
			}
		}
	}
	return nil
}

func collectCascadeTokenUsage(ctx context.Context, ls lsclient.API, cascadeID string) map[string]uint64 {
	if isNilLS(ls) || strings.TrimSpace(cascadeID) == "" {
		return nil
	}
	prov, ok := ls.(lsclient.TokenUsageProvider)
	if !ok {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	uCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	u, err := prov.GetCascadeTokenUsage(uCtx, cascadeID)
	if err != nil || u == nil {
		return nil
	}
	var total uint64
	if u.InputTokens > 0 {
		total += uint64(u.InputTokens)
	}
	if u.OutputTokens > 0 {
		total += uint64(u.OutputTokens)
	}
	if u.CacheReadTokens > 0 {
		total += uint64(u.CacheReadTokens)
	}
	if u.CacheWriteTokens > 0 {
		total += uint64(u.CacheWriteTokens)
	}
	if u.ThinkingTokens > 0 {
		total += uint64(u.ThinkingTokens)
	}
	if total == 0 {
		return nil
	}
	return map[string]uint64{"total": total}
}

func buildInboundWorkerPrompt(op remoteOpMessage, effectivePolicy string) string {
	var b strings.Builder
	member := normalizeMember(op.MemberName)
	fmt.Fprintf(&b, "You are remote Comlink worker @%s executing task %q (generation %d) for Nexum Swarm %s.\n\n",
		member, op.TaskName, op.Generation, op.SwarmID)
	if strings.TrimSpace(op.ReworkNotes) != "" {
		fmt.Fprintf(&b, "## Rework Notes (IMPORTANT — Address All Feedback)\n%s\n\n", strings.TrimSpace(op.ReworkNotes))
	}
	if strings.TrimSpace(op.Purpose) != "" {
		fmt.Fprintf(&b, "## Task Purpose\n%s\n\n", strings.TrimSpace(op.Purpose))
	}
	if strings.TrimSpace(op.AcceptanceCriteria) != "" {
		fmt.Fprintf(&b, "## Acceptance Criteria\n%s\n\n", strings.TrimSpace(op.AcceptanceCriteria))
	}
	if strings.TrimSpace(op.Brief) != "" {
		fmt.Fprintf(&b, "## Assignment Brief\n%s\n\n", strings.TrimSpace(op.Brief))
	}
	if len(op.Outputs) > 0 {
		fmt.Fprintf(&b, "## Declared Output Slots\n%s\n\n", strings.Join(op.Outputs, ", "))
	}
	if len(op.OwnedPaths) > 0 {
		fmt.Fprintf(&b, "## Owned Paths (Edit ONLY these paths)\n%s\n\n", strings.Join(op.OwnedPaths, ", "))
	}
	if len(op.ReadPaths) > 0 {
		fmt.Fprintf(&b, "## Read-Only Reference Paths\n%s\n\n", strings.Join(op.ReadPaths, ", "))
	}
	if op.ReadOnly {
		b.WriteString("## Mode\nThis task is READ-ONLY. Do NOT modify repository files.\n\n")
	}
	fmt.Fprintf(&b, "## Effective Permission Policy\n%s\n\n", effectivePolicy)
	b.WriteString(`## Remote Comlink Direct-Response Protocol (MANDATORY)
- You are running on a remote Comlink worker host without local enrollment in the parent swarm's MCP database.
- DO NOT call nex_work_report, nex_wait, nex_task_claim, nex_board_read, or any other nex_* swarm MCP tools.
- Complete the task directly and return your final deliverable as your final message. The Comlink daemon automatically signs and transmits your OpWorkReport back to the parent swarm.
- You may respond either in plain markdown/text OR as a JSON object:
  {"summary": "<concise 1-2 sentence summary>", "outcome": "completed", "content": "<full deliverable>"}
  (Valid outcome values: "completed", "attempted", "failed_safely", "specification_defect_reported".)
`)
	return b.String()
}

func buildInboundReviewPrompt(op remoteOpMessage, effectivePolicy string) string {
	var b strings.Builder
	member := normalizeMember(op.MemberName)
	fmt.Fprintf(&b, "You are independent read-only remote Comlink witness @%s reviewing task %q (generation %d, assignee @%s) for Nexum Swarm %s.\n\n",
		member, op.TaskName, op.Generation, normalizeMember(op.Assignee), op.SwarmID)
	if strings.TrimSpace(op.Purpose) != "" {
		fmt.Fprintf(&b, "## Task Purpose\n%s\n\n", strings.TrimSpace(op.Purpose))
	}
	if strings.TrimSpace(op.AcceptanceCriteria) != "" {
		fmt.Fprintf(&b, "## Acceptance Criteria\n%s\n\n", strings.TrimSpace(op.AcceptanceCriteria))
	}
	if strings.TrimSpace(op.Brief) != "" {
		fmt.Fprintf(&b, "## Verifier Brief\n%s\n\n", strings.TrimSpace(op.Brief))
	}
	if strings.TrimSpace(op.ReportSummary) != "" {
		fmt.Fprintf(&b, "## Worker Report Summary\n%s\n\n", strings.TrimSpace(op.ReportSummary))
	}
	if strings.TrimSpace(op.ArtifactDigest) != "" {
		fmt.Fprintf(&b, "## Artifact SHA-256 Digest\n%s\n\n", strings.TrimSpace(op.ArtifactDigest))
	}
	if len(op.OwnedPaths) > 0 {
		fmt.Fprintf(&b, "## Task Owned Paths\n%s\n\n", strings.Join(op.OwnedPaths, ", "))
	}
	if len(op.ReadPaths) > 0 {
		fmt.Fprintf(&b, "## Task Read Paths\n%s\n\n", strings.Join(op.ReadPaths, ", "))
	}
	fmt.Fprintf(&b, "## Effective Permission Policy\n%s (strictly read-only)\n\n", effectivePolicy)
	b.WriteString("## Full Deliverable Content\n")
	if op.ArtifactPreview != "" {
		b.WriteString(op.ArtifactPreview)
		if !strings.HasSuffix(op.ArtifactPreview, "\n") {
			b.WriteByte('\n')
		}
	} else {
		b.WriteString("(empty artifact payload)\n")
	}
	b.WriteString(`
## Remote Comlink Witness Review Protocol (MANDATORY)
- You are strictly READ-ONLY. Never edit or create files.
- DO NOT call nex_witness_review, nex_wait, nex_board_read, or any other nex_* swarm MCP tools. The Comlink daemon automatically transmits your signed OpWitnessReview back to the parent swarm.
- Respond ONLY with a valid JSON object containing an explicit boolean "dissent" and a concise evidence-backed "assessment":
  {"dissent": false, "assessment": "<evidence-backed verdict verifying every acceptance criterion or listing concrete blocking defects>"}
- Set "dissent": false ONLY when ALL acceptance criteria are verified; otherwise set "dissent": true. Any non-JSON reply or missing boolean "dissent" fails closed as dissent=true.
`)
	return b.String()
}

func buildRemoteChildCoordinatorPrompt(
	childSwarmID, parentSwarmID, parentTaskName, title, goalPurpose, constraints, permPolicy string,
	grant swarm.DelegationGrant,
	seedEntries []swarm.BlackboardEntry,
) string {
	var b strings.Builder
	fmt.Fprintf(&b, "You are the coordinator of delegated remote child Nexum Swarm %q", childSwarmID)
	if strings.TrimSpace(title) != "" {
		fmt.Fprintf(&b, " (%s)", strings.TrimSpace(title))
	}
	fmt.Fprintf(&b, " for parent swarm %q", parentSwarmID)
	if strings.TrimSpace(parentTaskName) != "" {
		fmt.Fprintf(&b, " (parent task %q)", strings.TrimSpace(parentTaskName))
	}
	b.WriteString(".\n\n")

	fmt.Fprintf(&b, "## Goal\n%s\n\n", strings.TrimSpace(goalPurpose))

	if strings.TrimSpace(constraints) != "" {
		fmt.Fprintf(&b, "## Constraints\n%s\n\n", strings.TrimSpace(constraints))
	}
	if len(grant.PathEnvelope) > 0 {
		fmt.Fprintf(&b, "## Path Envelope (Edit ONLY within these paths)\n%s\n\n", strings.Join(grant.PathEnvelope, ", "))
	}
	if grant.RemoteMemberQuota > 0 || permPolicy != "" || grant.Depth > 0 {
		b.WriteString("## Delegation Policy\n")
		if permPolicy != "" {
			fmt.Fprintf(&b, "- Permission Policy: %s\n", permPolicy)
		}
		if grant.RemoteMemberQuota > 0 {
			fmt.Fprintf(&b, "- Remote Member Quota: %d\n", grant.RemoteMemberQuota)
		}
		if grant.Depth > 0 {
			fmt.Fprintf(&b, "- Nesting Depth: %d\n", grant.Depth)
		}
		b.WriteByte('\n')
	}
	if len(seedEntries) > 0 {
		fmt.Fprintf(&b, "## Seeded Blackboard Summary (%d entries)\n", len(seedEntries))
		const maxSeedSummary = 20
		for i, ent := range seedEntries {
			if i >= maxSeedSummary {
				fmt.Fprintf(&b, "- ... (+%d more entries; inspect via nex_blackboard_query)\n", len(seedEntries)-maxSeedSummary)
				break
			}
			line := fmt.Sprintf("- [%s/%s] %s",
				nonEmptyString(ent.Kind, "entry"),
				nonEmptyString(ent.Domain, "general"),
				truncateRunes(strings.TrimSpace(ent.Title), 120))
			if body := truncateRunes(strings.TrimSpace(ent.Body), 240); body != "" {
				line += ": " + body
			}
			b.WriteString(line + "\n")
		}
		b.WriteByte('\n')
	}
	fmt.Fprintf(&b, "## Execution & Completion Protocol (MANDATORY)\n"+
		"- Your delegated child swarm %q is already initialized and enrolled in the local Nectere MCP server.\n"+
		"- Plan and execute child tasks, workers, and independent verifiers using nex_* MCP tools (nex_task_create, nex_worker_spawn, nex_blackboard_query, nex_swarm_status, nex_wait).\n"+
		"- When all child tasks have settled and deliverables are verified, finish the child swarm via `nex_worker_manage(swarm_id=%q, action=\"finish\", status=\"completed\")` so the daemon automatically streams the signed RemoteChildProofArchive and reverse code sync back to the parent swarm.\n",
		childSwarmID, childSwarmID)
	return b.String()
}

var fencedJSONBlockRe = regexp.MustCompile("(?s)^```(?:json)?\\s*(\\{.*\\})\\s*```$")
var anyFencedBlockRe = regexp.MustCompile("(?s)```([a-zA-Z0-9_-]*)\\s*(.*?)\\s*```")

type workerReportEnvelope struct {
	Summary string `json:"summary"`
	Outcome string `json:"outcome"`
	Content string `json:"content"`
}

func parseWorkerOutcome(raw string) (nex.WorkOutcome, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return nex.WorkCompleted, true
	case string(nex.WorkCompleted):
		return nex.WorkCompleted, true
	case string(nex.WorkAttempted):
		return nex.WorkAttempted, true
	case string(nex.WorkFailedSafely):
		return nex.WorkFailedSafely, true
	case string(nex.WorkSpecDefect):
		return nex.WorkSpecDefect, true
	default:
		return "", false
	}
}

// parseWorkerReportReply parses an optional top-level JSON envelope {summary, outcome, content}
// (raw or single fenced ```json block) and falls back cleanly to plain LastReply.
func parseWorkerReportReply(lastReply string) (content, summary string, outcome nex.WorkOutcome) {
	trimmed := strings.TrimSpace(lastReply)
	candidate := ""
	if strings.HasPrefix(trimmed, "{") && strings.HasSuffix(trimmed, "}") {
		candidate = trimmed
	} else if m := fencedJSONBlockRe.FindStringSubmatch(trimmed); len(m) >= 2 {
		candidate = strings.TrimSpace(m[1])
	}
	if candidate != "" {
		var env workerReportEnvelope
		if err := json.Unmarshal([]byte(candidate), &env); err == nil {
			outVal, validOut := parseWorkerOutcome(env.Outcome)
			envContent := strings.TrimSpace(env.Content)
			envSummary := strings.TrimSpace(env.Summary)
			if envContent != "" || (envSummary != "" && validOut && env.Outcome != "") {
				if !validOut {
					outVal = nex.WorkCompleted
				}
				if envContent == "" {
					envContent = trimmed
				}
				if envSummary == "" {
					envSummary = firstLineSummary(envContent, 240)
				}
				return envContent, envSummary, outVal
			}
		}
	}
	return trimmed, firstLineSummary(trimmed, 240), nex.WorkCompleted
}

type reviewVerdictEnvelope struct {
	Dissent    *bool  `json:"dissent"`
	Assessment string `json:"assessment"`
}

func evaluateReviewJSONObject(cand string) (isObj bool, hasBool bool, dissent bool, assessment string) {
	var rawObj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(cand), &rawObj); err != nil || rawObj == nil {
		return false, false, true, ""
	}
	var env reviewVerdictEnvelope
	if err := json.Unmarshal([]byte(cand), &env); err != nil || env.Dissent == nil {
		return true, false, true, ""
	}
	return true, true, *env.Dissent, strings.TrimSpace(env.Assessment)
}

func extractInlineJSONObjects(s string) []string {
	var out []string
	for i := 0; i < len(s); i++ {
		if s[i] != '{' {
			continue
		}
		dec := json.NewDecoder(strings.NewReader(s[i:]))
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			continue
		}
		trimmed := strings.TrimSpace(string(raw))
		if strings.HasPrefix(trimmed, "{") && strings.HasSuffix(trimmed, "}") {
			out = append(out, trimmed)
		}
		if off := int(dec.InputOffset()); off > 1 {
			i += off - 1
		}
	}
	return out
}

// parseReviewVerdictReply parses a verifier reply strictly FAIL-CLOSED:
//   - If the entire trimmed reply is a single valid JSON object, evaluates it directly.
//   - Otherwise inspects EVERY JSON fenced block, the first-{-to-last-} span, and any
//     inline JSON objects outside fenced blocks.
//   - Returns dissent=false ONLY if at least one JSON object parsed, zero JSON fenced
//     blocks were malformed, and EVERY parsed JSON object contained an explicit JSON
//     boolean "dissent": false. Any conflicting dissent=true, missing/null/non-bool
//     dissent, malformed JSON fence, or unparseable reply fails closed as dissent=true.
func parseReviewVerdictReply(lastReply string) (dissent bool, assessment string) {
	trimmed := strings.TrimSpace(lastReply)
	if trimmed == "" {
		return true, "fail-closed dissent: remote verifier returned empty reply"
	}

	// Fast path: when the entire trimmed reply is a single standalone JSON object,
	// evaluate it directly so escaped markdown fences inside "assessment" cannot interfere.
	if strings.HasPrefix(trimmed, "{") && strings.HasSuffix(trimmed, "}") {
		if isObj, hasBool, d, a := evaluateReviewJSONObject(trimmed); isObj {
			if !hasBool {
				return true, fmt.Sprintf("fail-closed dissent: verifier JSON missing explicit boolean \"dissent\" field (raw: %s)",
					truncateRunes(trimmed, 400))
			}
			if a == "" {
				if d {
					a = "Dissenting verdict from remote verifier."
				} else {
					a = "Approved by remote verifier."
				}
			}
			return d, a
		}
	}

	var candidates []string
	seenCand := make(map[string]struct{})
	addCandidate := func(s string) {
		s = strings.TrimSpace(s)
		if s == "" {
			return
		}
		if _, dup := seenCand[s]; dup {
			return
		}
		seenCand[s] = struct{}{}
		candidates = append(candidates, s)
	}

	// Inspect ALL fenced blocks; strip all fenced spans before scanning inline JSON.
	hasMalformedJSONFence := false
	fenceMatches := anyFencedBlockRe.FindAllStringSubmatchIndex(trimmed, -1)
	var outsideBuf strings.Builder
	cursor := 0
	for _, loc := range fenceMatches {
		outsideBuf.WriteString(trimmed[cursor:loc[0]])
		outsideBuf.WriteByte(' ')
		cursor = loc[1]

		lang := strings.TrimSpace(trimmed[loc[2]:loc[3]])
		body := strings.TrimSpace(trimmed[loc[4]:loc[5]])
		if strings.EqualFold(lang, "json") || (lang == "" && strings.HasPrefix(body, "{")) {
			var probe map[string]json.RawMessage
			if err := json.Unmarshal([]byte(body), &probe); err != nil || probe == nil {
				hasMalformedJSONFence = true
			} else {
				addCandidate(body)
			}
		}
	}
	outsideBuf.WriteString(trimmed[cursor:])
	outsideText := outsideBuf.String()
	if strings.Contains(outsideText, "```") {
		hasMalformedJSONFence = true
	}

	// Also consider first-{-to-last-} span and any inline JSON objects outside fences.
	if start := strings.IndexByte(trimmed, '{'); start >= 0 {
		if end := strings.LastIndexByte(trimmed, '}'); end > start {
			addCandidate(trimmed[start : end+1])
		}
	}
	for _, inlineObj := range extractInlineJSONObjects(outsideText) {
		addCandidate(inlineObj)
	}

	parsedCount := 0
	sawDissentTrue := false
	sawInvalidOrMissing := false
	lastDissentAssessment := ""
	lastApproveAssessment := ""

	for _, cand := range candidates {
		isObj, hasBool, d, a := evaluateReviewJSONObject(cand)
		if !isObj {
			continue
		}
		parsedCount++
		if !hasBool {
			sawInvalidOrMissing = true
			continue
		}
		if d {
			sawDissentTrue = true
			if a != "" {
				lastDissentAssessment = a
			}
		} else if a != "" {
			lastApproveAssessment = a
		}
	}

	if sawDissentTrue {
		if lastDissentAssessment == "" {
			lastDissentAssessment = "Dissenting verdict from remote verifier."
		}
		return true, lastDissentAssessment
	}
	if hasMalformedJSONFence {
		return true, fmt.Sprintf("fail-closed dissent: verifier reply contained malformed JSON fenced block (raw: %s)",
			truncateRunes(trimmed, 400))
	}
	if parsedCount == 0 {
		return true, fmt.Sprintf("fail-closed dissent: unparseable verifier response (expected JSON {\"dissent\": bool, \"assessment\": string}): %s",
			truncateRunes(trimmed, 400))
	}
	if sawInvalidOrMissing {
		return true, fmt.Sprintf("fail-closed dissent: verifier JSON missing explicit boolean \"dissent\" field (raw: %s)",
			truncateRunes(trimmed, 400))
	}
	if lastApproveAssessment == "" {
		lastApproveAssessment = "Approved by remote verifier."
	}
	return false, lastApproveAssessment
}

func firstLineSummary(s string, maxRunes int) string {
	for _, line := range strings.Split(s, "\n") {
		l := strings.TrimSpace(line)
		if l != "" {
			return truncateRunes(l, maxRunes)
		}
	}
	return ""
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	var b strings.Builder
	count := 0
	for _, r := range s {
		if count >= maxRunes {
			break
		}
		b.WriteRune(r)
		count++
	}
	return b.String()
}

func sanitizeIDToken(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return "x"
	}
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return truncateRunes(b.String(), 40)
}
