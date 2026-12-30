package comlinkbridge

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/coordinator"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// EnvInboundTimeoutSec configures the default per-task timeout (in seconds) for
	// inbound Comlink task_dispatch and review_request executions (default 20m).
	EnvInboundTimeoutSec = "NECTERE_COMLINK_INBOUND_TIMEOUT_SEC"
	// EnvInboundPolicy configures the host-side fail-closed PermissionPolicy ceiling
	// for inbound Comlink executions ("strict" < "bounded_research" < "yolo").
	EnvInboundPolicy = "NECTERE_COMLINK_INBOUND_POLICY"

	// EnvRemoteGoCache configures the explicit sticky GOCACHE directory used by
	// remote Comlink tasks (defaults to ~/.cache/nectere-go-build/<repo_fp_short>).
	EnvRemoteGoCache = "NECTERE_REMOTE_GOCACHE"
	// EnvRemoteGoCacheRoot optionally overrides the parent root directory under
	// which per-repo <repo_fp_short> sticky build caches are stored.
	EnvRemoteGoCacheRoot       = "NECTERE_REMOTE_GOCACHE_ROOT"
	defaultRemoteGoCacheSubdir = "nectere-go-build"

	defaultInboundTaskTimeout           = 60 * time.Minute
	defaultInboundWaitPollInterval      = 500 * time.Millisecond
	defaultTaskProgressInterval         = 2 * time.Second
	defaultMidTaskSafeStepTimeout       = 5 * time.Second
	defaultMidTaskSafeStepPoll          = 150 * time.Millisecond
	defaultMidTaskWaitIdleTimeout       = 4 * time.Second
	defaultMidTaskActionTimeout         = 3 * time.Second
	maxProgressRecentSteps              = 8
	maxProgressReplyExcerpt             = 240
	maxProgressErrorExcerpt             = 512
	maxProgressStepDetail               = 160
	defaultInboundShutdownCancelTimeout = 5 * time.Second
	defaultInboundReportSendTimeout     = 30 * time.Second
	defaultInboundCodeSyncSendTimeout   = 2 * time.Minute
	defaultInboundReportMaxAttempts     = 3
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

// inboundMemberLockKey serializes concurrent inbound task/review executions for the
// same logical member BEFORE acquiring h.execSem so one member cannot burn >1 host slot.
type inboundMemberLockKey struct {
	peerNumber string
	swarmID    string
	memberName string
}

type inboundMemberLockEntry struct {
	sem  chan struct{} // cap 1 mutex channel supporting context cancellation
	refs int           // guarded by h.memberLocksMu (holder + queued waiters)
}

func (h *InboundDaemonHandler) acquireMemberLock(ctx context.Context, peerNumber, swarmID, memberName string) (func(), bool) {
	if h == nil {
		return func() {}, true
	}
	if ctx != nil && ctx.Err() != nil {
		return nil, false
	}
	key := inboundMemberLockKey{
		peerNumber: strings.TrimSpace(peerNumber),
		swarmID:    strings.TrimSpace(swarmID),
		memberName: normalizeMember(memberName),
	}

	h.memberLocksMu.Lock()
	if h.memberLocks == nil {
		h.memberLocks = make(map[inboundMemberLockKey]*inboundMemberLockEntry)
	}
	ent := h.memberLocks[key]
	if ent == nil {
		ent = &inboundMemberLockEntry{sem: make(chan struct{}, 1)}
		h.memberLocks[key] = ent
	}
	ent.refs++
	h.memberLocksMu.Unlock()

	decrementRef := func() {
		h.memberLocksMu.Lock()
		ent.refs--
		if ent.refs == 0 && h.memberLocks[key] == ent {
			delete(h.memberLocks, key)
		}
		h.memberLocksMu.Unlock()
	}

	if ctx == nil {
		ent.sem <- struct{}{}
	} else {
		select {
		case ent.sem <- struct{}{}:
		case <-ctx.Done():
			decrementRef()
			return nil, false
		}
	}

	var releaseOnce sync.Once
	return func() {
		releaseOnce.Do(func() {
			<-ent.sem
			decrementRef()
		})
	}, true
}

func (h *InboundDaemonHandler) dispatchInboundTaskAsync(meta InboundMessageContext, op remoteOpMessage, releaseSlot func()) error {
	key := inboundExecKey{
		peerNumber: meta.PeerNumber,
		swarmID:    strings.TrimSpace(op.SwarmID),
		memberName: normalizeMember(op.MemberName),
		taskName:   strings.TrimSpace(op.TaskName),
		generation: op.Generation,
		opKind:     OpTaskDispatch,
	}
	handle, started, err := h.beginInboundExec(key)
	if err != nil {
		if releaseSlot != nil {
			releaseSlot()
		}
		return err
	}
	if !started {
		if releaseSlot != nil {
			releaseSlot()
		}
		_ = preloadInboundTaskBundles(h.fed, meta.PeerNumber, op, true)
		log.Printf("[comlinkbridge/inbound_runner] deduplicated task_dispatch (peer=%.16s swarm=%s member=%s task=%s gen=%d)",
			key.peerNumber, key.swarmID, key.memberName, key.taskName, key.generation)
		return nil
	}
	// Consume all incoming git_bundle transfers (primary + sibling CodeSyncs) synchronously
	// so they cannot be evicted while queued on execSem before executeInboundTask runs.
	bundles := preloadInboundTaskBundles(h.fed, meta.PeerNumber, op, false)
	h.kickoffPreloadedBundleImports(meta, op, bundles)
	go func() {
		recordDone := false
		defer func() {
			if releaseSlot != nil {
				releaseSlot()
			}
			h.finishInboundExec(key, handle, recordDone)
		}()
		recordDone = h.executeInboundTask(meta, op, bundles, handle)
	}()
	return nil
}

func (h *InboundDaemonHandler) dispatchInboundReviewAsync(meta InboundMessageContext, op remoteOpMessage, releaseSlot func()) error {
	key := inboundExecKey{
		peerNumber: meta.PeerNumber,
		swarmID:    strings.TrimSpace(op.SwarmID),
		memberName: normalizeMember(op.MemberName),
		taskName:   strings.TrimSpace(op.TaskName),
		generation: op.Generation,
		opKind:     OpReviewRequest,
	}
	handle, started, err := h.beginInboundExec(key)
	if err != nil {
		if releaseSlot != nil {
			releaseSlot()
		}
		return err
	}
	if !started {
		if releaseSlot != nil {
			releaseSlot()
		}
		_ = preloadInboundTaskBundles(h.fed, meta.PeerNumber, op, true)
		log.Printf("[comlinkbridge/inbound_runner] deduplicated review_request (peer=%.16s swarm=%s member=%s task=%s gen=%d)",
			key.peerNumber, key.swarmID, key.memberName, key.taskName, key.generation)
		return nil
	}
	// Consume all incoming git_bundle transfers synchronously so they cannot be
	// evicted while queued on execSem before executeInboundReview runs.
	bundles := preloadInboundTaskBundles(h.fed, meta.PeerNumber, op, false)
	h.kickoffPreloadedBundleImports(meta, op, bundles)
	go func() {
		recordDone := false
		defer func() {
			if releaseSlot != nil {
				releaseSlot()
			}
			h.finishInboundExec(key, handle, recordDone)
		}()
		recordDone = h.executeInboundReview(meta, op, bundles, handle)
	}()
	return nil
}

func (h *InboundDaemonHandler) executeInboundTask(meta InboundMessageContext, op remoteOpMessage, bundles []remoteRepoBundle, handle *inboundRunHandle) bool {
	baseCtx := h.execCtx
	if handle != nil && handle.ctx != nil {
		baseCtx = handle.ctx
	}
	releaseMember, ok := h.acquireMemberLock(baseCtx, meta.PeerNumber, op.SwarmID, op.MemberName)
	if !ok {
		return false
	}
	defer releaseMember()
	releaseExec, ok := h.acquireExecSlot(baseCtx, false)
	if !ok {
		return false
	}
	defer releaseExec()
	if h.isRunCanceled(handle) {
		return false
	}

	runCtx, cancel := context.WithTimeout(baseCtx, h.taskTimeout)
	defer cancel()

	resolved := resolveInboundModel(runCtx, h.opts.LS, op, false)
	if handle != nil {
		handle.setCurrentModel(resolved.Enum, resolved.Label)
	}
	att := buildInboundAttestation(op, resolved)
	effectivePolicy := clampInboundPermissionPolicyWithPeer(op.PermissionPolicy, h.opts.PermissionPolicy, h.peerMaxPolicy(meta.PeerNumber), op.ReadOnly, false)
	fallbackDir := h.resolveRepoDir(op.SwarmID, op.TaskName, "", "", op.CodeSync)
	wsURIs := filterLocalWorkspaceURIs(op.WorkspaceURIs, fallbackDir)

	agentName := nonEmptyString(op.Agent, defaultWorkerAgentName)
	memberNorm := normalizeMember(op.MemberName)

	sendFailure := func(reason string, tokenUsage map[string]uint64, usageDetail *lsclient.TokenUsage) {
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
			UsageDetail: usageDetail,
		}); err != nil {
			log.Printf("[comlinkbridge/inbound_runner] SendWorkReport(failed_safely swarm=%s member=%s task=%s): %v",
				op.SwarmID, memberNorm, op.TaskName, err)
		}
	}

	if h.isRunCanceled(handle) {
		return false
	}
	elRes := revalidateInboundEligibility(meta, op, resolved, false, true)
	if handle != nil {
		handle.setEligibilityState(elRes.advice.Work, elRes, op.SpecRevision)
	}
	if !elRes.allowed() {
		sendFailure(elRes.failureReason(), nil, nil)
		return true
	}
	advice := elRes.advice
	if op.ArtifactPacketRef != nil && op.ArtifactPreview == "" {
		verified, err := h.fetchInboundArtifactPacket(runCtx, meta, *op.ArtifactPacketRef, op.ArtifactSHA256)
		if err != nil {
			if h.isClosing() || h.isRunCanceled(handle) {
				return false
			}
			log.Printf("[comlinkbridge/inbound_runner] packet_mesh task artifact verification failed (swarm=%s member=%s task=%s): %v",
				op.SwarmID, memberNorm, op.TaskName, err)
			sendFailure(fmt.Sprintf("remote worker packet_mesh artifact verification failed: %v", err), nil, nil)
			return true
		}
		op.ArtifactPreview = string(verified.Payload)
	}

	var taskWT *remoteTaskWorktree
	hasIncomingCS := len(bundles) > 0 || (op.CodeSync != nil && op.CodeSync.Mode != "" && op.CodeSync.Mode != CodeSyncModeNone)
	if !op.ReadOnly || hasIncomingCS {
		wt, wtErr := h.unpackRemoteTaskWorktreesForPeer(runCtx, meta, op, bundles)
		if wtErr != nil {
			if h.isClosing() || h.isRunCanceled(handle) {
				return false
			}
			log.Printf("[comlinkbridge/inbound_runner] isolated worktree setup failed (swarm=%s member=%s task=%s): %v",
				op.SwarmID, memberNorm, op.TaskName, wtErr)
			sendFailure(fmt.Sprintf("remote worker isolated git worktree setup failed: %v", wtErr), nil, nil)
			return true
		}
		if wt != nil {
			taskWT = wt
			defer func() {
				if taskWT != nil {
					h.removeTaskWorktrees(taskWT)
				}
			}()
			if len(taskWT.wsURIs) > 0 {
				wsURIs = append([]string(nil), taskWT.wsURIs...)
			} else {
				wsURIs = []string{taskWT.uri}
			}
		}
	}
	if h.isRunCanceled(handle) {
		return false
	}

	tags, auth := h.remoteTaskTags(runCtx, op, false, op.fariBinding != "" && op.fariDispatchID != "")
	defer auth.close()
	cascadeID, err := h.opts.LS.StartCascade(runCtx, lsclient.StartCascadeParams{
		AgentName:      agentName,
		RequestedModel: resolved.Enum,
		WorkspaceURIs:  wsURIs,
		Tags:           tags,
		Title:          fmt.Sprintf("[Nectere Remote @%s] %s", memberNorm, truncateRunes(op.TaskName, 48)),
	})
	if err != nil {
		if h.isClosing() || h.isRunCanceled(handle) {
			return false
		}
		log.Printf("[comlinkbridge/inbound_runner] worker StartCascade failed (swarm=%s member=%s task=%s): %v",
			op.SwarmID, memberNorm, op.TaskName, err)
		sendFailure(fmt.Sprintf("remote worker StartCascade failed: %v", err), nil, nil)
		return true
	}

	if !h.attachRunCascade(handle, cascadeID) {
		cancelCascadeBounded(h.opts.LS, cascadeID)
		return false
	}
	defer h.unregisterActiveCascade(cascadeID)
	auth.bind(cascadeID)

	prompt := buildInboundWorkerPromptWithWorktree(op, effectivePolicy, taskWT) + advice.Prompt()
	if auth != nil {
		defer h.attachTaskFari(runCtx, meta, op, cascadeID, resolved.Enum, &prompt)()
	}
	msgID := fmt.Sprintf("comlink-in-%s-%s-%s-g%d-task",
		sanitizeIDToken(op.SwarmID), sanitizeIDToken(memberNorm), sanitizeIDToken(op.TaskName), op.Generation)
	if err := h.opts.LS.SendUserCascadeMessage(runCtx, lsclient.SendMessageParams{
		CascadeID:       cascadeID,
		Prompt:          prompt,
		PlanModel:       resolved.Enum,
		ClientMessageID: msgID,
	}); err != nil {
		if h.isClosing() || h.isRunCanceled(handle) {
			h.ensureRunCascadeCanceled(handle, cascadeID)
			return false
		}
		log.Printf("[comlinkbridge/inbound_runner] worker SendUserCascadeMessage failed (swarm=%s member=%s task=%s cascade=%s): %v",
			op.SwarmID, memberNorm, op.TaskName, cascadeID, err)
		usageDetail := collectCascadeTokenUsageDetail(h.execCtx, h.opts.LS, cascadeID)
		sendFailure(fmt.Sprintf("remote worker SendUserCascadeMessage failed: %v", err), tokenUsageDetailToMap(usageDetail), usageDetail)
		return true
	}

	snap, waitErr := h.driveInboundCascade(runCtx, handle, cascadeID, effectivePolicy)
	if waitErr != nil {
		if h.isClosing() || h.isRunCanceled(handle) {
			h.ensureRunCascadeCanceled(handle, cascadeID)
			return false
		}
		if errors.Is(waitErr, context.DeadlineExceeded) || errors.Is(runCtx.Err(), context.DeadlineExceeded) {
			cancelCascadeBounded(h.opts.LS, cascadeID)
		}
		usageDetail := collectCascadeTokenUsageDetail(h.execCtx, h.opts.LS, cascadeID)
		log.Printf("[comlinkbridge/inbound_runner] worker execution failed (swarm=%s member=%s task=%s cascade=%s): %v",
			op.SwarmID, memberNorm, op.TaskName, cascadeID, waitErr)
		sendFailure(fmt.Sprintf("remote worker execution failed: %v", waitErr), tokenUsageDetailToMap(usageDetail), usageDetail)
		return true
	}

	if h.isClosing() || h.isRunCanceled(handle) {
		return false
	}

	if handle != nil && handle.switchEpoch.Load() > 0 {
		if curEnum, curLabel := handle.currentModel(); curEnum != "" {
			if updated := buildInboundAttestation(op, lsclient.ResolvedModel{Enum: curEnum, Label: curLabel}); updated != nil {
				att = updated
			}
		}
	}

	usageDetail := collectCascadeTokenUsageDetail(h.execCtx, h.opts.LS, cascadeID)
	tokenUsage := tokenUsageDetailToMap(usageDetail)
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
		sendFailure(reason, tokenUsage, usageDetail)
		return true
	}

	content, summary, outcome := parseWorkerReportReply(lastReply)
	slot := ""
	if outcome == nex.WorkCompleted && len(op.Outputs) > 0 {
		slot = strings.TrimSpace(op.Outputs[0])
	}

	var preparedCS *PreparedCodeSync
	if !op.ReadOnly && taskWT != nil && !taskWT.readOnly && (outcome == nex.WorkCompleted || outcome == nex.WorkAttempted || outcome == nex.WorkSpecDefect) {
		syncCtx, syncCancel := context.WithTimeout(h.execCtx, defaultInboundCodeSyncSendTimeout)
		cs, syncWarn, syncErr := h.captureRemoteTaskReverseCodeSync(syncCtx, meta, op, taskWT)
		syncCancel()
		if syncWarn != "" {
			log.Printf("[comlinkbridge/inbound_runner] WARNING %s (swarm=%s member=%s task=%s)",
				syncWarn, op.SwarmID, memberNorm, op.TaskName)
			warnLine := fmt.Sprintf("[code_sync warning: %s]", syncWarn)
			if trimmed := strings.TrimSpace(summary); trimmed != "" {
				summary = trimmed + "\n" + warnLine
			} else {
				summary = warnLine
			}
		}
		if syncErr != nil {
			if h.isClosing() || h.isRunCanceled(handle) {
				return false
			}
			if outcome == nex.WorkSpecDefect {
				log.Printf("[comlinkbridge/inbound_runner] best-effort reverse code_sync failed on spec defect (swarm=%s member=%s task=%s): %v",
					op.SwarmID, memberNorm, op.TaskName, syncErr)
			} else {
				log.Printf("[comlinkbridge/inbound_runner] reverse code_sync failed (swarm=%s member=%s task=%s): %v",
					op.SwarmID, memberNorm, op.TaskName, syncErr)
				sendFailure(fmt.Sprintf("remote worker reverse code_sync failed: %v", syncErr), tokenUsage, usageDetail)
				return true
			}
		} else if cs != nil && cs.Spec.Mode != "" && cs.Spec.Mode != CodeSyncModeNone {
			preparedCS = cs
			summary = appendCodeSyncSummaryLine(summary, op.SwarmID, op.TaskName, taskWT.gen, cs.Spec)
		}
	}

	// Release read-only ro-cache ref BEFORE emitting OpWorkReport so any immediate
	// follow-up review on the same host observes refCount==0 and runs git status verification.
	if taskWT != nil && taskWT.readOnly {
		h.removeTaskWorktrees(taskWT)
		taskWT = nil
	}

	if h.fed != nil && !h.isRunCanceled(handle) {
		reportTimeout := defaultInboundReportSendTimeout
		if preparedCS != nil {
			reportTimeout = defaultInboundCodeSyncSendTimeout
		}
		req := WorkReportRequest{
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
			UsageDetail: usageDetail,
			CodeSync:    preparedCS,
		}
		var lastSendErr error
		for attempt := 1; attempt <= defaultInboundReportMaxAttempts; attempt++ {
			if h.isClosing() || h.isRunCanceled(handle) {
				break
			}
			sendCtx, sendCancel := context.WithTimeout(h.execCtx, reportTimeout)
			lastSendErr = h.fed.SendWorkReport(sendCtx, meta.PeerNumber, req)
			sendCancel()
			if lastSendErr == nil || errors.Is(lastSendErr, context.Canceled) || strings.Contains(lastSendErr.Error(), "no comlink circuit") {
				break
			}
			log.Printf("[comlinkbridge/inbound_runner] SendWorkReport attempt %d/%d failed (swarm=%s member=%s task=%s): %v",
				attempt, defaultInboundReportMaxAttempts, op.SwarmID, memberNorm, op.TaskName, lastSendErr)
			if attempt < defaultInboundReportMaxAttempts {
				backoff := time.Duration(attempt*attempt) * 2 * time.Second
				timer := time.NewTimer(backoff)
				select {
				case <-timer.C:
				case <-h.execCtx.Done():
					timer.Stop()
					return false
				}
			}
		}
	}
	return true
}

func (h *InboundDaemonHandler) executeInboundReview(meta InboundMessageContext, op remoteOpMessage, bundles []remoteRepoBundle, handle *inboundRunHandle) bool {
	baseCtx := h.execCtx
	if handle != nil && handle.ctx != nil {
		baseCtx = handle.ctx
	}
	releaseMember, ok := h.acquireMemberLock(baseCtx, meta.PeerNumber, op.SwarmID, op.MemberName)
	if !ok {
		return false
	}
	defer releaseMember()
	releaseExec, ok := h.acquireExecSlot(baseCtx, true)
	if !ok {
		return false
	}
	defer releaseExec()
	if h.isRunCanceled(handle) {
		return false
	}

	runCtx, cancel := context.WithTimeout(baseCtx, h.taskTimeout)
	defer cancel()

	resolved := resolveInboundModel(runCtx, h.opts.LS, op, true)
	att := buildInboundAttestation(op, resolved)
	// Verifiers are ALWAYS clamped <= bounded_research (read-only), even if op or host allows yolo.
	effectivePolicy := clampInboundPermissionPolicyWithPeer(op.PermissionPolicy, h.opts.PermissionPolicy, h.peerMaxPolicy(meta.PeerNumber), true, true)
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
		reviewReq := WitnessReviewRequest{
			SwarmID:     op.SwarmID,
			MemberName:  op.MemberName,
			TaskName:    op.TaskName,
			Generation:  op.Generation,
			Dissent:     dissent,
			Assessment:  assessment,
			Attestation: att,
		}
		for attempt := 1; attempt <= defaultInboundReportMaxAttempts; attempt++ {
			if h.isClosing() {
				break
			}
			sendCtx, sendCancel := context.WithTimeout(h.execCtx, defaultInboundReportSendTimeout)
			err := h.fed.SendWitnessReview(sendCtx, meta.PeerNumber, reviewReq)
			sendCancel()
			if err == nil || errors.Is(err, context.Canceled) || strings.Contains(err.Error(), "no comlink circuit") {
				break
			}
			log.Printf("[comlinkbridge/inbound_runner] SendWitnessReview attempt %d/%d failed (swarm=%s member=%s task=%s): %v",
				attempt, defaultInboundReportMaxAttempts, op.SwarmID, memberNorm, op.TaskName, err)
			if attempt < defaultInboundReportMaxAttempts {
				backoff := time.Duration(attempt*attempt) * 2 * time.Second
				timer := time.NewTimer(backoff)
				select {
				case <-timer.C:
				case <-h.execCtx.Done():
					timer.Stop()
					return
				}
			}
		}
	}

	if h.isRunCanceled(handle) {
		return false
	}

	elRes := revalidateInboundEligibility(meta, op, resolved, true, true)
	if handle != nil {
		handle.setEligibilityState(elRes.advice.Work, elRes, op.SpecRevision)
	}
	if !elRes.allowed() {
		sendReview(true, elRes.failureReason())
		return true
	}
	advice := elRes.advice
	if op.ArtifactPacketRef != nil && op.ArtifactPreview == "" {
		verified, err := h.fetchInboundArtifactPacket(runCtx, meta, *op.ArtifactPacketRef, op.ArtifactSHA256)
		if err != nil {
			if h.isClosing() || h.isRunCanceled(handle) {
				return false
			}
			log.Printf("[comlinkbridge/inbound_runner] packet_mesh review artifact verification failed (swarm=%s member=%s task=%s): %v",
				op.SwarmID, memberNorm, op.TaskName, err)
			sendReview(true, fmt.Sprintf("fail-closed dissent: packet_mesh artifact verification failed: %v", err))
			return true
		}
		op.ArtifactPreview = string(verified.Payload)
	}

	var reviewWT *remoteTaskWorktree
	hasIncomingCS := len(bundles) > 0 || (op.CodeSync != nil && op.CodeSync.Mode != "" && op.CodeSync.Mode != CodeSyncModeNone)
	if hasIncomingCS {
		wt, wtErr := h.unpackRemoteTaskWorktreesForPeer(runCtx, meta, op, bundles)
		if wtErr != nil {
			if h.isClosing() || h.isRunCanceled(handle) {
				return false
			}
			log.Printf("[comlinkbridge/inbound_runner] verifier code_sync unpack failed (swarm=%s member=%s task=%s): %v",
				op.SwarmID, memberNorm, op.TaskName, wtErr)
			sendReview(true, fmt.Sprintf("fail-closed dissent: remote verifier code_sync worktree unpack failed: %v", wtErr))
			return true
		}
		if wt != nil {
			reviewWT = wt
			defer h.removeTaskWorktrees(reviewWT)
			if len(reviewWT.wsURIs) > 0 {
				wsURIs = reviewWT.wsURIs
			} else if reviewWT.uri != "" {
				wsURIs = []string{reviewWT.uri}
			}
			bundleCtx, bundleCancel := context.WithTimeout(runCtx, 5*time.Second)
			reviewWT.diffBundle = buildRemoteReviewDiffBundle(bundleCtx, op, reviewWT)
			bundleCancel()
		}
	}

	tags, auth := h.remoteTaskTags(runCtx, op, true, op.fariBinding != "" && op.fariDispatchID != "")
	defer auth.close()
	cascadeID, err := h.opts.LS.StartCascade(runCtx, lsclient.StartCascadeParams{
		AgentName:      agentName,
		RequestedModel: resolved.Enum,
		WorkspaceURIs:  wsURIs,
		Tags:           tags,
		Title:          fmt.Sprintf("[Nectere Remote Review @%s] %s", memberNorm, truncateRunes(op.TaskName, 44)),
	})
	if err != nil {
		if h.isClosing() || h.isRunCanceled(handle) {
			return false
		}
		log.Printf("[comlinkbridge/inbound_runner] verifier StartCascade failed (swarm=%s member=%s task=%s): %v",
			op.SwarmID, memberNorm, op.TaskName, err)
		sendReview(true, fmt.Sprintf("fail-closed dissent: remote verifier StartCascade failed: %v", err))
		return true
	}

	if !h.attachRunCascade(handle, cascadeID) {
		cancelCascadeBounded(h.opts.LS, cascadeID)
		return false
	}
	defer h.unregisterActiveCascade(cascadeID)
	auth.bind(cascadeID)

	prompt := buildInboundReviewPrompt(op, effectivePolicy, reviewWT) + advice.Prompt()
	if auth != nil {
		defer h.attachTaskFari(runCtx, meta, op, cascadeID, resolved.Enum, &prompt)()
	}
	msgID := fmt.Sprintf("comlink-in-%s-%s-%s-g%d-review",
		sanitizeIDToken(op.SwarmID), sanitizeIDToken(memberNorm), sanitizeIDToken(op.TaskName), op.Generation)
	if err := h.opts.LS.SendUserCascadeMessage(runCtx, lsclient.SendMessageParams{
		CascadeID:       cascadeID,
		Prompt:          prompt,
		PlanModel:       resolved.Enum,
		ClientMessageID: msgID,
	}); err != nil {
		if h.isClosing() || h.isRunCanceled(handle) {
			h.ensureRunCascadeCanceled(handle, cascadeID)
			return false
		}
		log.Printf("[comlinkbridge/inbound_runner] verifier SendUserCascadeMessage failed (swarm=%s member=%s task=%s cascade=%s): %v",
			op.SwarmID, memberNorm, op.TaskName, cascadeID, err)
		sendReview(true, fmt.Sprintf("fail-closed dissent: remote verifier SendUserCascadeMessage failed: %v", err))
		return true
	}

	snap, waitErr := h.driveInboundCascade(runCtx, handle, cascadeID, effectivePolicy)
	if waitErr != nil {
		if h.isClosing() || h.isRunCanceled(handle) {
			h.ensureRunCascadeCanceled(handle, cascadeID)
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

	if h.isClosing() || h.isRunCanceled(handle) {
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
// blocking WaitForConversationFullyIdle RPC, emitting periodic best-effort
// OpTaskProgress telemetry and looping cleanly across mid-task model switches.
func (h *InboundDaemonHandler) driveInboundCascade(
	runCtx context.Context,
	handle *inboundRunHandle,
	cascadeID string,
	effectivePolicy string,
) (*lsclient.TrajectorySnapshot, error) {
	pollInterval := h.waitPollInterval
	if pollInterval <= 0 {
		pollInterval = defaultInboundWaitPollInterval
	}
	progressInterval := h.taskProgressInterval
	if progressInterval <= 0 {
		progressInterval = defaultTaskProgressInterval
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

	emitProgressEnabled := handle != nil && (handle.key.opKind == OpTaskDispatch || handle.key.opKind == OpReviewRequest) && handle.key.peerNumber != "" && h.fed != nil
	if handle != nil && handle.key.opKind == OpTaskDispatch {
		handle.openForTaper()
		defer handle.closeForTaper()
	}
	driveStartedAt := h.clock().UTC()
	var lastProgressSentAt time.Time
	lastProgressStep := -1

	var pollTick uint64
	const childSweepEveryNTicks = 10
	pollOnce := func(watchCtx context.Context) int {
		if watchCtx.Err() != nil {
			return 0
		}
		pollTick++
		handled := 0
		selfOK := false
		if snap, sErr := h.opts.LS.GetCascadeTrajectory(watchCtx, cascadeID); sErr == nil && snap != nil {
			selfOK = true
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
			if emitProgressEnabled && !h.isRunCanceled(handle) && !handle.midTaskSwitching.Load() {
				now := h.clock().UTC()
				curStep := int(snap.StepCount)
				shouldEmit := false
				if curStep > 0 && curStep != lastProgressStep {
					shouldEmit = true
				} else if lastProgressSentAt.IsZero() {
					if now.Sub(driveStartedAt) >= progressInterval {
						shouldEmit = true
					}
				} else if now.Sub(lastProgressSentAt) >= progressInterval {
					shouldEmit = true
				}
				if shouldEmit {
					prog := h.buildRemoteTaskProgress(watchCtx, handle, cascadeID, snap, now)
					lastProgressSentAt = now
					lastProgressStep = prog.StepCount
					sendCtx, sendCancel := context.WithTimeout(watchCtx, time.Second)
					_ = h.fed.SendTaskProgress(sendCtx, handle.key.peerNumber, prog)
					sendCancel()
				}
			}
		}
		// Avoid hammering GetAllCascadeTrajectories on every poll tick; only scan all
		// trajectories on GetCascadeTrajectory failure or every Nth tick to catch any
		// spawned child subagent waiting steps.
		if !selfOK || pollTick%childSweepEveryNTicks == 0 {
			if summaries, err := h.opts.LS.GetAllCascadeTrajectories(watchCtx); err == nil {
				for cid, sum := range summaries {
					if selfOK && cid == cascadeID {
						continue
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
		}
		return handled
	}

	for {
		if runCtx.Err() != nil {
			return nil, runCtx.Err()
		}
		var epochBefore uint64
		if handle != nil {
			if err := handle.waitIfMidTaskSwitching(runCtx); err != nil {
				return nil, err
			}
			if swErr := handle.switchFailure(); swErr != nil {
				return nil, swErr
			}
			epochBefore = handle.switchEpoch.Load()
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

		if handle != nil {
			if h.isClosing() || h.isRunCanceled(handle) || runCtx.Err() != nil {
				if waitErr != nil {
					return nil, waitErr
				}
				if runCtx.Err() != nil {
					return nil, runCtx.Err()
				}
				return nil, context.Canceled
			}
			if handle.midTaskSwitching.Load() {
				if err := handle.waitIfMidTaskSwitching(runCtx); err != nil {
					return nil, err
				}
			}
			if swErr := handle.switchFailure(); swErr != nil {
				return nil, swErr
			}
			if handle.switchEpoch.Load() != epochBefore {
				continue
			}
		}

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

		if handle != nil {
			if handle.midTaskSwitching.Load() {
				if err := handle.waitIfMidTaskSwitching(runCtx); err != nil {
					return nil, err
				}
			}
			if swErr := handle.switchFailure(); swErr != nil {
				return nil, swErr
			}
			if handle.switchEpoch.Load() != epochBefore {
				if h.isClosing() || h.isRunCanceled(handle) || runCtx.Err() != nil {
					if runCtx.Err() != nil {
						return nil, runCtx.Err()
					}
					return nil, context.Canceled
				}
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

		if handle != nil && handle.key.opKind == OpTaskDispatch {
			closed, swErr := handle.tryCloseForTaper(epochBefore)
			if swErr != nil {
				return nil, swErr
			}
			if !closed {
				continue
			}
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

func (h *InboundDaemonHandler) fetchInboundArtifactPacket(
	ctx context.Context,
	meta InboundMessageContext,
	ref RemoteArtifactPacketRef,
	expectedSHA string,
) (VerifiedRemoteArtifactPacket, error) {
	if h == nil || h.fed == nil {
		return VerifiedRemoteArtifactPacket{}, ErrPacketSpillUnavailable
	}
	fetcher := h.fed.PacketMeshFetcher()
	if fetcher == nil {
		return VerifiedRemoteArtifactPacket{}, ErrPacketSpillUnavailable
	}
	var expectedPub ed25519.PublicKey
	if meta.PeerPub != nil && len(meta.PeerPub.Signing) == ed25519.PublicKeySize {
		expectedPub = ed25519.PublicKey(slices.Clone(meta.PeerPub.Signing))
	} else {
		expectedPub = h.fed.peerDaemonPublicKey(meta.PeerNumber)
	}
	verified, err := FetchVerifiedRemoteArtifactPacket(ctx, FetchVerifiedRemoteArtifactPacketRequest{
		Fetcher:           fetcher,
		Ref:               ref,
		ExpectedAuthorPub: expectedPub,
		MaxBytes:          h.maxTransferBytes,
	})
	if err != nil {
		return VerifiedRemoteArtifactPacket{}, err
	}
	if want := strings.TrimSpace(expectedSHA); want != "" && !strings.EqualFold(verified.Ref.TotalSHA256, want) {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: artifact digest %s != expected %s", ErrPacketDigest, verified.Ref.TotalSHA256, want)
	}
	return verified, nil
}
