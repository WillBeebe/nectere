package comlinkbridge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/pactum"
)

func (h *InboundDaemonHandler) checkAndRecordNonce(nonceKey string, expiresAt, now time.Time) bool {
	if h.fed != nil {
		return h.fed.CheckAndRecordGrantNonce(nonceKey, expiresAt, now)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for k, exp := range h.seenLocalNonces {
		if !exp.IsZero() && now.After(exp.Add(1*time.Hour)) {
			delete(h.seenLocalNonces, k)
		}
	}
	if _, exists := h.seenLocalNonces[nonceKey]; exists {
		return true
	}
	h.seenLocalNonces[nonceKey] = expiresAt
	return false
}

func (h *InboundDaemonHandler) upsertChildRecord(rec RemoteChildRecord) {
	if h.fed != nil {
		h.fed.UpsertRemoteChild(rec)
	} else {
		now := h.clock()
		if rec.CreatedAt.IsZero() {
			rec.CreatedAt = now
		}
		rec.UpdatedAt = now
		h.mu.Lock()
		if prev := h.localChildren[rec.ChildSwarmID]; prev != nil {
			if rec.ProtectedScope == nil && prev.ProtectedScope != nil {
				rec.ProtectedScope = cloneProtectedScopePtr(prev.ProtectedScope)
			}
			if rec.PolicySHA == "" && prev.PolicySHA != "" {
				rec.PolicySHA = prev.PolicySHA
			}
		}
		cp := cloneRemoteChildRecord(rec)
		h.localChildren[rec.ChildSwarmID] = &cp
		h.mu.Unlock()
	}
	if rec.Direction == "inbound" {
		h.notifyWatcher()
	}
}

func (h *InboundDaemonHandler) getChildRecord(childSwarmID string) (RemoteChildRecord, bool) {
	if h.fed != nil {
		return h.fed.GetRemoteChild(childSwarmID)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	rec := h.localChildren[childSwarmID]
	if rec == nil {
		return RemoteChildRecord{}, false
	}
	return cloneRemoteChildRecord(*rec), true
}

func (h *InboundDaemonHandler) listChildRecords() []RemoteChildRecord {
	if h.fed != nil {
		return h.fed.ListRemoteChildren()
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]RemoteChildRecord, 0, len(h.localChildren))
	for _, rec := range h.localChildren {
		if rec != nil {
			out = append(out, cloneRemoteChildRecord(*rec))
		}
	}
	return out
}

// DispatchRemoteChildSwarm registers the active delegated child lease on parentSwarmID,
// snapshots parent contract/hazard blackboard entries if blackboardSeedRaw is nil,
// streams optional git_bundle CodeSync + child_swarm_dispatch over FederationBridge, and
// persists the outbound RemoteChildRecord in daemon-wide comlink_federation.json.
func (h *InboundDaemonHandler) DispatchRemoteChildSwarm(
	ctx context.Context,
	peer string,
	parentSwarmID, parentTaskName, childSwarmID string,
	payload RemoteChildDispatchPayload,
	codeSync *PreparedCodeSync,
) error {
	if h == nil || h.swarms == nil || h.fed == nil {
		return errors.New("comlinkbridge: daemon handler not fully initialized")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if payload.Grant == nil {
		return errors.New("comlinkbridge: delegation grant is required")
	}
	if payload.ProtectedScope != nil || payload.PolicySHA != "" {
		var scopeVal modelguide.ProtectedScope
		if payload.ProtectedScope != nil {
			scopeVal = *payload.ProtectedScope
		}
		normScope, normSHA, vErr := validateChildGrantEligibility(payload.ProtectedScope != nil, scopeVal, payload.PolicySHA != "", payload.PolicySHA)
		if vErr != nil {
			return vErr
		}
		payload.ProtectedScope = &normScope
		payload.PolicySHA = normSHA
	}
	if err := h.swarms.ValidateRemoteChildReview(parentSwarmID); err != nil {
		return err
	}
	if childSwarmID == "" {
		childSwarmID = payload.Grant.ChildSwarmID
	}
	peerNum, protoVer, err := h.fed.resolvePeerCircuit(ctx, peer)
	if err != nil {
		return err
	}
	if protoVer == ComlinkProtoV1 {
		return ErrRemoteParentUnsupported
	}
	if payload.PactumAgreement == nil {
		if boundary := h.resolvedPactumBoundary(); boundary != nil {
			if prev := h.fed.CachedPactumAgreement(peerNum); prev != nil {
				localPol := h.resolvedLocalPactumPolicy()
				localPartyID := ""
				if localPol != nil {
					localPartyID = localPol.PartyID
				} else if kp, kErr := h.fed.LocalPactumKeypair(""); kErr == nil {
					localPartyID = kp.PartyID
				}
				var basePol pactum.Policy
				if localPol != nil {
					basePol = *localPol
				} else {
					basePol = policyFromAgreedTerms(localPartyID, prev.Terms)
				}
				childPol := NarrowPolicyForChild(basePol, payload.Grant, payload.AncestorWitnessIDs, payload.PermissionPolicy)
				localKey, kErr := h.fed.LocalPactumKeypair(childPol.PartyID)
				if kErr != nil {
					return kErr
				}
				peerPartyID := otherAgreementParty(prev.Terms.Parties, childPol.PartyID)
				pinnedKeys, pErr := h.fed.PeerPactumPinnedKeys(peerNum, childPol.PartyID, peerPartyID)
				if pErr != nil {
					return pErr
				}
				amended, aErr := boundary.EnsureAttenuatedAgreement(ctx, peerNum, prev, childPol, localKey, pinnedKeys[peerPartyID])
				if aErr != nil {
					return aErr
				}
				payload.PactumAgreement = amended
			}
		}
	}
	var seedRaw json.RawMessage
	if seed, err := h.swarms.SnapshotBlackboardForRemoteChild(parentSwarmID); err == nil && len(seed) > 0 {
		seedRaw, _ = json.Marshal(seed)
	}
	payloadRaw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	var csMode, csBase string
	if codeSync != nil {
		csMode = codeSync.Spec.Mode
		csBase = codeSync.Spec.BaseSHA
		if csBase == "" {
			csBase = codeSync.Spec.CommitSHA
		}
	}
	prev, hadPrior := h.getChildRecord(childSwarmID)
	if hadPrior && (prev.Direction != "outbound" || (prev.ChildPeerNumber != "" && prev.ChildPeerNumber != peerNum)) {
		return fmt.Errorf("comlinkbridge: child swarm %q already registered with conflicting ownership (direction=%s peer=%.16s)", childSwarmID, prev.Direction, prev.ChildPeerNumber)
	}
	h.upsertChildRecord(RemoteChildRecord{
		ChildSwarmID:        childSwarmID,
		ParentSwarmID:       parentSwarmID,
		ParentTaskName:      parentTaskName,
		ParentTaskID:        payload.Grant.ParentTaskID,
		ChildPeerNumber:     peerNum,
		DelegatePubID:       payload.Grant.DelegatePubID,
		DelegationGrantHash: swarm.DelegationGrantHash(*payload.Grant),
		RemoteMemberQuota:   payload.Grant.RemoteMemberQuota,
		Direction:           "outbound",
		Status:              "active",
		CodeSyncMode:        csMode,
		CodeSyncRepoDir:     h.resolveRepoDir(parentSwarmID, parentTaskName, childSwarmID, "", nil),
		CodeSyncBaseSHA:     csBase,
		PolicySHA:           payload.PolicySHA,
		ProtectedScope:      cloneProtectedScopePtr(payload.ProtectedScope),
	})
	if parentTaskName != "" {
		if err := h.swarms.RegisterRemoteDelegatedChild(parentSwarmID, parentTaskName, childSwarmID); err != nil {
			if !hadPrior {
				h.fed.deleteRemoteChild(childSwarmID)
			}
			return err
		}
	}
	if err := h.fed.DispatchChildSwarmWithSync(ctx, peerNum, parentSwarmID, parentTaskName, childSwarmID, payloadRaw, seedRaw, codeSync); err != nil {
		if !hadPrior && isNonQueuedDispatchError(err) {
			h.fed.deleteRemoteChild(childSwarmID)
		}
		return err
	}
	return nil
}

func (h *InboundDaemonHandler) resolvedPactumBoundary() PactumBoundary {
	if h == nil {
		return nil
	}
	if h.pactumBoundary != nil {
		return h.pactumBoundary
	}
	if h.fed != nil {
		return h.fed.PactumBoundary()
	}
	return nil
}

func (h *InboundDaemonHandler) resolvedLocalPactumPolicy() *pactum.Policy {
	if h == nil {
		return nil
	}
	if h.localPactumPolicy != nil {
		return clonePactumPolicy(h.localPactumPolicy)
	}
	if h.fed != nil {
		return h.fed.LocalPactumPolicy()
	}
	return nil
}

func (h *InboundDaemonHandler) pactumPinnedKeysForInbound(meta InboundMessageContext, ag *pactum.Agreement) (map[string]string, error) {
	if h == nil || h.fed == nil {
		return nil, errors.New("comlinkbridge: federation bridge unavailable for pactum verification")
	}
	localPub := h.fed.DaemonPublic()
	localB64, err := PactumPublicKeyFromNex(&localPub)
	if err != nil {
		return nil, err
	}
	peerPub := meta.PeerPub
	if peerPub == nil {
		h.fed.mu.Lock()
		if c := h.fed.circuits[meta.PeerNumber]; c != nil {
			peerPub = c.peerPub
		}
		h.fed.mu.Unlock()
	}
	peerB64, err := PactumPublicKeyFromNex(peerPub)
	if err != nil {
		return nil, err
	}
	var parties []string
	if ag != nil && len(ag.Terms.Parties) == 2 {
		parties = ag.Terms.Parties
	} else if cur := h.fed.CachedPactumAgreement(meta.PeerNumber); cur != nil && len(cur.Terms.Parties) == 2 {
		parties = cur.Terms.Parties
	}
	localPartyID := ""
	if lp := h.resolvedLocalPactumPolicy(); lp != nil && lp.PartyID != "" {
		localPartyID = lp.PartyID
	}
	if localPartyID == "" && ag != nil {
		for _, app := range ag.Approvals {
			if app.PublicKey == localB64 {
				localPartyID = app.PartyID
				break
			}
		}
	}
	if localPartyID == "" {
		h.fed.mu.Lock()
		localPartyID = strings.TrimSpace(h.fed.selfNumber)
		h.fed.mu.Unlock()
		if localPartyID == "" {
			localPartyID = localPub.ID()
		}
	}
	peerPartyID := otherAgreementParty(parties, localPartyID)
	if peerPartyID == "" {
		peerPartyID = meta.PeerNumber
	}
	return map[string]string{
		localPartyID: localB64,
		peerPartyID:  peerB64,
	}, nil
}

func (h *InboundDaemonHandler) verifyInboundPactumDispatch(meta InboundMessageContext, op remoteOpMessage) error {
	boundary := h.resolvedPactumBoundary()
	if boundary == nil {
		return nil
	}
	var pinnedKeys map[string]string
	if op.PactumAgreement != nil {
		var err error
		pinnedKeys, err = h.pactumPinnedKeysForInbound(meta, op.PactumAgreement)
		if err != nil {
			return &PermanentPactumError{Err: err}
		}
	}
	return boundary.VerifyInboundDispatch(meta.PeerNumber, op.PactumAgreementDigest, op.PactumRevision, op.PactumAgreement, pinnedKeys)
}

// HandleTaskDispatch processes an inbound task_dispatch frame strictly fail-closed
// against NECTERE_COMLINK_ALLOWED_PARENTS. When running via the built-in LS inbound
// runner (OnInboundTaskDispatch == nil && !isNilLS(h.opts.LS)), any attached
// CodeSyncSpec is deferred into the task's isolated detached git worktree so the
// remote host's base checkout is never modified.
func (h *InboundDaemonHandler) HandleTaskDispatch(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) (retErr error) {
	if err := h.requireAllowedParent(meta); err != nil {
		return err
	}
	if err := h.verifyInboundPactumDispatch(meta, op); err != nil {
		return err
	}
	if err := h.checkInboundPolicyPreflight(ctx, meta.PeerNumber, op.SwarmID, op.TaskName, op.RepoFingerprint, op.CodeSync, op.CodeSyncs, op.WorkspaceURIs, "", false); err != nil {
		return err
	}
	asyncLS := h.opts.OnInboundTaskDispatch == nil && !isNilLS(h.opts.LS)
	var releaseSlot func()
	if !asyncLS || !h.isInboundExecDuplicate(inboundExecKey{
		peerNumber: meta.PeerNumber,
		swarmID:    strings.TrimSpace(op.SwarmID),
		memberName: normalizeMember(op.MemberName),
		taskName:   strings.TrimSpace(op.TaskName),
		generation: op.Generation,
		opKind:     OpTaskDispatch,
	}) {
		var slotErr error
		releaseSlot, slotErr = h.acquirePeerExecutionSlot(meta.PeerNumber)
		if slotErr != nil {
			return slotErr
		}
	}
	slotHandedOff := false
	defer func() {
		if !slotHandedOff && releaseSlot != nil {
			releaseSlot()
		}
	}()
	attempt, complete, err := h.admitInboundAction(meta, op)
	if err != nil {
		return err
	}
	if complete {
		return nil
	}
	if attempt != nil {
		defer func() {
			if retErr != nil {
				retErr = attempt.failed(retErr)
			} else {
				retErr = attempt.accepted()
			}
		}()
	}

	if h.opts.OnInboundTaskDispatch != nil {
		if op.CodeSync != nil && op.CodeSync.Mode != "" && op.CodeSync.Mode != CodeSyncModeNone {
			repoDir := h.resolveRepoDirForSwarm(ctx, op.SwarmID, op.TaskName, "", "", op.CodeSync)
			gen := int(op.Generation)
			if gen <= 0 {
				gen = 1
			}
			if err := h.applyCodeSyncSpec(ctx, meta.PeerNumber, repoDir, op.SwarmID, op.TaskName, gen, op.CodeSync); err != nil {
				return fmt.Errorf("apply task_dispatch code_sync: %w", err)
			}
		}
		dispatchOp := op
		if peerMax := h.peerMaxPolicy(meta.PeerNumber); peerMax != "" {
			dispatchOp.PermissionPolicy = clampInboundPermissionPolicyWithPeer(op.PermissionPolicy, h.opts.PermissionPolicy, peerMax, op.ReadOnly, false)
		}
		return h.opts.OnInboundTaskDispatch(ctx, meta, dispatchOp)
	}
	if !isNilLS(h.opts.LS) {
		slotHandedOff = true
		return h.dispatchInboundTaskAsync(meta, op, releaseSlot)
	}
	if op.CodeSync != nil && op.CodeSync.Mode != "" && op.CodeSync.Mode != CodeSyncModeNone {
		repoDir := h.resolveRepoDirForSwarm(ctx, op.SwarmID, op.TaskName, "", "", op.CodeSync)
		gen := int(op.Generation)
		if gen <= 0 {
			gen = 1
		}
		if err := h.applyCodeSyncSpec(ctx, meta.PeerNumber, repoDir, op.SwarmID, op.TaskName, gen, op.CodeSync); err != nil {
			return fmt.Errorf("apply task_dispatch code_sync: %w", err)
		}
	}
	return nil
}

// HandleWorkReportCodeSync verifies and applies a remote worker's reverse CodeSyncSpec
// onto the parent repository's disjoint local staging ref
// refs/nectere/<swarmID>/<taskName>/g<gen>/out WITHOUT checking out over or modifying
// the parent working tree, index, or HEAD.
func (h *InboundDaemonHandler) HandleWorkReportCodeSync(
	ctx context.Context,
	meta InboundMessageContext,
	swarmID, memberName, taskName string,
	gen int,
	codeSync *CodeSyncSpec,
) error {
	if codeSync == nil || codeSync.Mode == "" || codeSync.Mode == CodeSyncModeNone {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if gen <= 0 {
		return fmt.Errorf("%w: invalid reverse code_sync generation %d", ErrInvalidGitSpec, gen)
	}
	stagingRef, err := BuildDisjointRefName(swarmID, taskName, gen, CodeSyncDirectionOut)
	if err != nil {
		return fmt.Errorf("comlinkbridge: invalid reverse code_sync staging ref: %w", err)
	}
	if err := ValidateGitSHA(codeSync.CommitSHA); err != nil {
		return fmt.Errorf("comlinkbridge: invalid reverse code_sync commit_sha: %w", err)
	}
	repoDir := h.resolveRepoDirForSwarm(ctx, swarmID, taskName, "", "", codeSync)
	if repoDir == "" {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("comlinkbridge: resolve parent git repo for reverse code_sync (%s/%s g%d): %w", swarmID, taskName, gen, err)
		}
		return fmt.Errorf("comlinkbridge: cannot resolve parent git repo for reverse code_sync (%s/%s g%d)", swarmID, taskName, gen)
	}
	if fp := strings.TrimSpace(codeSync.RepoFingerprint); fp != "" {
		localFP, fpErr := ComputeRepoFingerprint(ctx, repoDir)
		if fpErr != nil {
			return fmt.Errorf("comlinkbridge: compute parent repo fingerprint: %w", fpErr)
		}
		if localFP != fp {
			return fmt.Errorf("comlinkbridge: reverse code_sync repo fingerprint mismatch: parent=%s remote=%s", localFP, fp)
		}
	}
	// ApplyCodeSync with empty TargetBranch fetches and verifies CommitSHA strictly into
	// the object store / isolated fetch ref without touching HEAD, index, or working tree.
	if err := h.applyCodeSyncSpec(ctx, meta.PeerNumber, repoDir, swarmID, taskName, gen, codeSync); err != nil {
		return fmt.Errorf("comlinkbridge: apply reverse work_report code_sync (%s/%s g%d): %w", swarmID, taskName, gen, err)
	}

	unlock, err := lockGitCommonDir(ctx, repoDir)
	if err != nil {
		return fmt.Errorf("comlinkbridge: lock parent git dir for staging ref: %w", err)
	}
	defer unlock()

	verifiedSHA, err := resolveCommitSHA(ctx, repoDir, codeSync.CommitSHA)
	if err != nil {
		return fmt.Errorf("comlinkbridge: verify reverse code_sync commit %s: %w", codeSync.CommitSHA, err)
	}
	if verifiedSHA != codeSync.CommitSHA {
		return fmt.Errorf("%w: resolved reverse commit %s != expected %s", ErrInvalidGitSpec, verifiedSHA, codeSync.CommitSHA)
	}
	if _, err := runHardenedGit(ctx, repoDir, "update-ref", "--", stagingRef, verifiedSHA); err != nil {
		return fmt.Errorf("comlinkbridge: update parent staging ref %s: %w", stagingRef, err)
	}
	if isolatedRef, refErr := buildIsolatedBundleFetchRef(swarmID, taskName, gen); refErr == nil && isolatedRef != "" && isolatedRef != stagingRef {
		_, _ = runHardenedGit(ctx, repoDir, "update-ref", "-d", "--", isolatedRef)
	}
	return nil
}

// HandleReviewRequest processes an inbound review_request frame fail-closed.
func (h *InboundDaemonHandler) HandleReviewRequest(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) (retErr error) {
	if err := h.requireAllowedParent(meta); err != nil {
		return err
	}
	if err := h.checkInboundPolicyPreflight(ctx, meta.PeerNumber, op.SwarmID, op.TaskName, op.RepoFingerprint, op.CodeSync, op.CodeSyncs, op.WorkspaceURIs, "", false); err != nil {
		return err
	}
	asyncLS := h.opts.OnInboundReviewRequest == nil && !isNilLS(h.opts.LS)
	var releaseSlot func()
	if !asyncLS || !h.isInboundExecDuplicate(inboundExecKey{
		peerNumber: meta.PeerNumber,
		swarmID:    strings.TrimSpace(op.SwarmID),
		memberName: normalizeMember(op.MemberName),
		taskName:   strings.TrimSpace(op.TaskName),
		generation: op.Generation,
		opKind:     OpReviewRequest,
	}) {
		var slotErr error
		releaseSlot, slotErr = h.acquirePeerExecutionSlot(meta.PeerNumber)
		if slotErr != nil {
			return slotErr
		}
	}
	slotHandedOff := false
	defer func() {
		if !slotHandedOff && releaseSlot != nil {
			releaseSlot()
		}
	}()
	attempt, complete, err := h.admitInboundAction(meta, op)
	if err != nil {
		return err
	}
	if complete {
		return nil
	}
	if attempt != nil {
		defer func() {
			if retErr != nil {
				retErr = attempt.failed(retErr)
			} else {
				retErr = attempt.accepted()
			}
		}()
	}

	if h.opts.OnInboundReviewRequest != nil {
		reviewOp := op
		if peerMax := h.peerMaxPolicy(meta.PeerNumber); peerMax != "" {
			reviewOp.PermissionPolicy = clampInboundPermissionPolicyWithPeer(op.PermissionPolicy, h.opts.PermissionPolicy, peerMax, true, true)
		}
		return h.opts.OnInboundReviewRequest(ctx, meta, reviewOp)
	}
	if !isNilLS(h.opts.LS) {
		slotHandedOff = true
		return h.dispatchInboundReviewAsync(meta, op, releaseSlot)
	}
	return nil
}

// HandleTaskCancel processes an inbound task_cancel frame fail-closed against
// NECTERE_COMLINK_ALLOWED_PARENTS, cancels matching active inbound execution
// contexts, and invokes ls.CancelCascadeInvocation safely.
func (h *InboundDaemonHandler) HandleTaskCancel(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error {
	if h == nil {
		return nil
	}
	if err := h.requireAllowedParent(meta); err != nil {
		return err
	}
	if h.opts.OnInboundTaskCancel != nil {
		if err := h.opts.OnInboundTaskCancel(ctx, meta, op); err != nil {
			return err
		}
	}

	swarmID := strings.TrimSpace(op.SwarmID)
	normMem := normalizeMember(op.MemberName)
	taskName := strings.TrimSpace(op.TaskName)
	convID := strings.TrimSpace(op.ConvID)
	if (swarmID == "" || normMem == "") && strings.HasPrefix(convID, "comlink:") {
		parts := strings.SplitN(strings.TrimPrefix(convID, "comlink:"), ":", 2)
		if len(parts) == 2 {
			if swarmID == "" {
				swarmID = strings.TrimSpace(parts[0])
			}
			if normMem == "" {
				normMem = normalizeMember(parts[1])
			}
		}
	}
	if swarmID == "" || (taskName == "" && normMem == "") {
		return nil
	}

	var cancels []context.CancelFunc
	var cascadeIDs []string
	h.mu.Lock()
	for k, run := range h.activeRuns {
		if run == nil {
			continue
		}
		if k.peerNumber != meta.PeerNumber {
			continue
		}
		if k.swarmID != swarmID {
			continue
		}
		if normMem != "" && k.memberName != normMem {
			continue
		}
		if taskName != "" && k.taskName != taskName {
			continue
		}
		if op.Generation > 0 && k.generation != op.Generation {
			continue
		}
		run.canceled = true
		if run.cancel != nil {
			cancels = append(cancels, run.cancel)
		}
		if !h.closed && run.cascadeID != "" && !run.cascadeCanceled {
			run.cascadeCanceled = true
			cascadeIDs = append(cascadeIDs, run.cascadeID)
		}
	}
	h.mu.Unlock()

	for _, cancelFn := range cancels {
		cancelFn()
	}
	if len(cascadeIDs) > 0 {
		cancelCascadesBounded(h.opts.LS, cascadeIDs)
	}
	return nil
}

// HandleChildSwarmDispatch verifies allowlist, Ed25519 key pin, DelegationGrant +
// GrantChain + RemoteMemberQuota + Nonce anti-replay + ExpiresAtUTC, unpacks
// optional CodeSyncSpec, initializes the isolated local child swarm, binds
// RemoteParentPeer, seeds parent contract/hazard blackboard entries, and persists
// the remote child record into daemon-wide comlink_federation.json.
func (h *InboundDaemonHandler) HandleChildSwarmDispatch(
	ctx context.Context,
	meta InboundMessageContext,
	swarmID, parentTaskName, childSwarmID string,
	grantRaw, blackboardSeedRaw json.RawMessage,
	codeSync *CodeSyncSpec,
) (retErr error) {
	if err := h.requireAllowedParent(meta); err != nil {
		return err
	}
	if h.swarms.ChildCreationRetired() {
		return swarm.ErrChildCreationRetired
	}
	if meta.ProtoVersion == ComlinkProtoV1 {
		return ErrRemoteParentUnsupported
	}
	if len(grantRaw) == 0 {
		return errors.New("comlinkbridge: missing delegation_grant_raw in child_swarm_dispatch")
	}

	payload, grant, protectedScope, policySHA, err := decodeAndValidateChildGrantEnvelope(grantRaw, parentTaskName)
	if err != nil {
		return err
	}
	if childSwarmID == "" {
		childSwarmID = grant.ChildSwarmID
	}
	if swarmID == "" {
		swarmID = grant.ParentSwarmID
	}
	if err := h.checkInboundPolicyPreflight(ctx, meta.PeerNumber, swarmID, parentTaskName, "", codeSync, nil, payload.WorkspaceURIs, payload.RepoDir, true); err != nil {
		return err
	}
	if boundary := h.resolvedPactumBoundary(); boundary != nil && payload.PactumAgreement != nil {
		pinnedKeys, pkErr := h.pactumPinnedKeysForInbound(meta, payload.PactumAgreement)
		if pkErr != nil {
			return &PermanentPactumError{Err: pkErr}
		}
		if vErr := boundary.VerifyInboundDispatch(meta.PeerNumber, payload.PactumAgreement.AgreementDigest, payload.PactumAgreement.Revision, payload.PactumAgreement, pinnedKeys); vErr != nil {
			return vErr
		}
	}
	if grant.ChildSwarmID == "" || grant.ChildSwarmID != childSwarmID {
		return fmt.Errorf("comlinkbridge: delegation grant child_swarm_id %q != %q", grant.ChildSwarmID, childSwarmID)
	}
	if grant.ParentSwarmID == "" || grant.ParentSwarmID != swarmID {
		return fmt.Errorf("comlinkbridge: delegation grant parent_swarm_id %q != %q", grant.ParentSwarmID, swarmID)
	}
	if grant.RemoteMemberQuota < 0 || grant.RemoteMemberQuota > swarm.HardMaxTreeMembers {
		return fmt.Errorf("comlinkbridge: invalid remote_member_quota %d", grant.RemoteMemberQuota)
	}

	if h.completedChildDelivery(meta, grant, parentTaskName, grantRaw, blackboardSeedRaw, codeSync) {
		return nil
	}
	now := h.clock().UTC()
	var expAt time.Time
	if grant.ExpiresAtUTC != "" {
		parsedExp, pErr := time.Parse(time.RFC3339Nano, grant.ExpiresAtUTC)
		if pErr != nil {
			return fmt.Errorf("comlinkbridge: invalid delegation grant expires_at_utc: %w", pErr)
		}
		expAt = parsedExp
		if !now.Before(expAt) {
			return fmt.Errorf("comlinkbridge: delegation grant expired at %s", grant.ExpiresAtUTC)
		}
	}

	var rootPub *nex.Public
	if payload.RootAuthorityPub != nil {
		rootPub = payload.RootAuthorityPub
	} else if grant.Depth == 1 {
		pubCopy := grant.ParentAuthorityPub
		rootPub = &pubCopy
	}
	if len(h.opts.AllowedRootAuthorityPubs) > 0 {
		if expectedRoot := strings.ToLower(strings.TrimSpace(h.opts.AllowedRootAuthorityPubs[meta.PeerNumber])); expectedRoot != "" {
			actualRoot := ""
			if rootPub != nil {
				actualRoot = rootPub.ID()
			} else if len(payload.GrantChain) > 0 {
				actualRoot = payload.GrantChain[0].ParentAuthorityPub.ID()
			}
			if actualRoot == "" || actualRoot != expectedRoot {
				return fmt.Errorf("comlinkbridge: delegation grant root authority %q does not match allowed root pin %q", actualRoot, expectedRoot)
			}
		}
	}
	if err := swarm.VerifyGrantChain(payload.GrantChain, &grant, rootPub, now); err != nil {
		return fmt.Errorf("comlinkbridge: delegation grant verification failed: %w", err)
	}

	if prev, hasRec := h.getChildRecord(childSwarmID); hasRec && (prev.Direction != "inbound" || prev.ParentPeerNumber != meta.PeerNumber) {
		return fmt.Errorf("comlinkbridge: child swarm %q already registered with conflicting ownership (direction=%s peer=%.16s)", childSwarmID, prev.Direction, nonEmptyString(prev.ParentPeerNumber, prev.ChildPeerNumber))
	}
	seedEntries, err := parseBlackboardSeedRaw(blackboardSeedRaw)
	if err != nil {
		return err
	}
	attempt, complete, err := h.admitChild(meta, grant, parentTaskName, grantRaw, blackboardSeedRaw, codeSync, expAt, now)
	if err != nil {
		return err
	}
	if complete {
		return nil
	}
	if attempt != nil {
		defer attempt.release()
		defer func() {
			if retErr != nil {
				retErr = attempt.failed(retErr)
			}
		}()
	} else {
		nonceKey := grant.RootSwarmID + ":" + grant.ParentSwarmID + ":" + grant.Nonce
		if h.checkAndRecordNonce(nonceKey, expAt, now) {
			return fmt.Errorf("comlinkbridge: replayed delegation grant nonce %q", grant.Nonce)
		}
	}
	repoDir := h.resolveRepoDir(swarmID, parentTaskName, childSwarmID, payload.RepoDir, codeSync)
	csMode := CodeSyncModeNone
	csBaseSHA := ""
	if (attempt == nil || !attempt.resume) && codeSync != nil && codeSync.Mode != "" && codeSync.Mode != CodeSyncModeNone {
		gen := int(grant.ParentGeneration)
		if gen <= 0 {
			gen = 1
		}
		if err := h.applyCodeSyncSpec(ctx, meta.PeerNumber, repoDir, childSwarmID, nonEmptyString(parentTaskName, "child_dispatch"), gen, codeSync); err != nil {
			return fmt.Errorf("comlinkbridge: apply child_swarm_dispatch code_sync: %w", err)
		}
		csMode = codeSync.Mode
		csBaseSHA = codeSync.CommitSHA
		if csBaseSHA == "" {
			csBaseSHA = codeSync.BaseSHA
		}
	}

	coordConvID := strings.TrimSpace(payload.CoordinatorConvID)
	if attempt != nil && attempt.record.CoordinatorConvID != "" {
		coordConvID = attempt.record.CoordinatorConvID
	}
	if attempt != nil && attempt.resume && coordConvID == "" {
		return errors.New("existing child lacks recorded coordinator identity")
	}
	autoBootCoord := false
	var resolvedCoordModel lsclient.ResolvedModel
	var coordWorkspaces []string
	if coordConvID == "" {
		if !isNilLS(h.opts.LS) {
			if h.isClosing() {
				return errors.New("comlinkbridge: inbound daemon handler is closed")
			}
			resolvedCoordModel = resolveInboundModel(ctx, h.opts.LS, remoteOpMessage{}, false)
			coordWorkspaces = filterLocalWorkspaceURIs(payload.WorkspaceURIs, repoDir)
			coordTitle := strings.TrimSpace(payload.Title)
			if coordTitle == "" {
				coordTitle = childSwarmID
			}
			startedCID, startErr := h.opts.LS.StartCascade(ctx, lsclient.StartCascadeParams{
				RequestedModel: resolvedCoordModel.Enum,
				WorkspaceURIs:  coordWorkspaces,
				Tags:           BuildRemoteChildCoordinatorTags(childSwarmID, swarmID),
				Title:          fmt.Sprintf("[Nectere Child Coordinator] %s", truncateRunes(coordTitle, 48)),
			})
			if startErr != nil {
				return fmt.Errorf("comlinkbridge: auto-boot remote child coordinator StartCascade failed: %w", startErr)
			}
			startedCID = strings.TrimSpace(startedCID)
			if startedCID == "" {
				return errors.New("comlinkbridge: auto-boot remote child coordinator StartCascade returned empty conversation ID")
			}
			coordConvID = startedCID
			autoBootCoord = true
		} else {
			coordConvID = "comlink-child:" + childSwarmID + ":coordinator"
		}
	}
	if err := attempt.checkpoint("coordinator_known", coordConvID); err != nil {
		return err
	}
	var coordIdentity *nex.Identity
	if h.opts.ChildCoordinatorIdentityFn != nil {
		coordIdentity = h.opts.ChildCoordinatorIdentityFn(grant)
	}
	if coordIdentity == nil && h.fed != nil && h.fed.DaemonPublic().ID() == grant.DelegatePubID {
		idCopy := h.fed.daemonIdentity()
		coordIdentity = &idCopy
	}

	goalPurpose := strings.TrimSpace(payload.GoalPurpose)
	if goalPurpose == "" {
		goalPurpose = fmt.Sprintf("Execute delegated remote child swarm %s for parent task %s", childSwarmID, nonEmptyString(parentTaskName, grant.ParentTaskID))
	}
	permPolicy := nonEmptyString(payload.PermissionPolicy, h.opts.PermissionPolicy)
	if permPolicy == "" {
		permPolicy = "strict"
	}
	if peerMax := h.peerMaxPolicy(meta.PeerNumber); peerMax != "" {
		clamped := clampInboundPermissionPolicyWithPeer(permPolicy, h.opts.PermissionPolicy, peerMax, false, false)
		if permissionPolicyRank(clamped, 0) < permissionPolicyRank(permPolicy, 0) {
			permPolicy = clamped
		}
	}

	initWorkspaces := payload.WorkspaceURIs
	if autoBootCoord && len(coordWorkspaces) > 0 {
		initWorkspaces = coordWorkspaces
	}
	if attempt == nil || !attempt.resume {
		if err := attempt.checkpoint("child_init_attempted", coordConvID); err != nil {
			return err
		}
		_, err = h.swarms.InitRemoteChildSwarm(ctx, swarm.InitRemoteChildSwarmRequest{
			Grant:               grant,
			GrantChain:          payload.GrantChain,
			RootAuthorityPub:    rootPub,
			ParentTaskName:      parentTaskName,
			Title:               payload.Title,
			GoalPurpose:         goalPurpose,
			Constraints:         payload.Constraints,
			PermissionPolicy:    permPolicy,
			AutoSettle:          payload.AutoSettle,
			AutoDispatch:        payload.AutoDispatch,
			WorkspaceURIs:       initWorkspaces,
			CoordinatorConvID:   coordConvID,
			CoordinatorIdentity: coordIdentity,
			AncestorWitnessIDs:  payload.AncestorWitnessIDs,
		})
		if err != nil {
			if autoBootCoord {
				cancelCascadeBounded(h.opts.LS, coordConvID)
			}
			return err
		}

	}
	if err := attempt.checkpoint("child_initialized", coordConvID); err != nil {
		return err
	}
	if err := h.swarms.SetRemoteParentPeer(childSwarmID, meta.PeerNumber); err != nil {
		if autoBootCoord {
			cancelCascadeBounded(h.opts.LS, coordConvID)
		}
		return fmt.Errorf("bind remote parent peer: %w", err)
	}
	if _, tokErr := EnsureChildCoordinatorExecToken(h.swarms, childSwarmID, coordConvID, 0); tokErr != nil {
		if errors.Is(tokErr, execauth.ErrMissingKey) {
			log.Printf("[comlinkbridge/daemon_handler] skipping child coordinator exec token for %s: %v", childSwarmID, tokErr)
		} else {
			if autoBootCoord {
				cancelCascadeBounded(h.opts.LS, coordConvID)
			}
			return fmt.Errorf("ensure child coordinator exec token: %w", tokErr)
		}
	}
	if len(seedEntries) > 0 {
		if err := h.swarms.SeedBlackboardSnapshot(childSwarmID, seedEntries); err != nil {
			if autoBootCoord {
				cancelCascadeBounded(h.opts.LS, coordConvID)
			}
			return fmt.Errorf("seed remote child blackboard: %w", err)
		}
	}

	h.upsertChildRecord(RemoteChildRecord{
		ChildSwarmID:        childSwarmID,
		ParentSwarmID:       swarmID,
		ParentTaskName:      parentTaskName,
		ParentTaskID:        grant.ParentTaskID,
		ParentPeerNumber:    meta.PeerNumber,
		DelegatePubID:       grant.DelegatePubID,
		DelegationGrantHash: swarm.DelegationGrantHash(grant),
		RemoteMemberQuota:   grant.RemoteMemberQuota,
		Direction:           "inbound",
		Status:              "active",
		CoordinatorConvID:   coordConvID,
		CodeSyncMode:        csMode,
		CodeSyncRepoDir:     repoDir,
		CodeSyncBaseSHA:     csBaseSHA,
		PolicySHA:           policySHA,
		ProtectedScope:      cloneProtectedScopePtr(protectedScope),
		CreatedAt:           now,
	})
	if attempt != nil {
		rec, _ := h.getChildRecord(childSwarmID)
		if err := attempt.finish(rec); err != nil {
			return err
		}
	}
	if autoBootCoord {
		prompt := buildRemoteChildCoordinatorPrompt(
			childSwarmID, swarmID, parentTaskName, payload.Title, goalPurpose, payload.Constraints, permPolicy, grant, seedEntries,
		)
		msgID := fmt.Sprintf("comlink-child-boot-%s", sanitizeIDToken(childSwarmID))
		h.kickoffRemoteChildCoordinatorAsync(childSwarmID, coordConvID, resolvedCoordModel.Enum, prompt, msgID)
	}
	return nil
}

// HandleChildSwarmPrune authorizes an inbound child_swarm_prune fail-closed against
// the verified parent peer, persisted inbound RemoteChildRecord, and DelegationGrant
// lineage (refusing to prune local nested children or children owned by another peer),
// then invokes PruneChildSwarm.
func (h *InboundDaemonHandler) HandleChildSwarmPrune(ctx context.Context, meta InboundMessageContext, swarmID, childSwarmID, reason string) error {
	if err := h.requireAllowedParent(meta); err != nil {
		return err
	}
	if meta.ProtoVersion == ComlinkProtoV1 {
		return ErrRemoteParentUnsupported
	}
	if meta.ProtoVersion != ComlinkProtoV2 {
		return fmt.Errorf("comlinkbridge: child_swarm_prune requires protocol v2 (got %d)", meta.ProtoVersion)
	}
	if strings.TrimSpace(childSwarmID) == "" || strings.TrimSpace(swarmID) == "" {
		return errors.New("comlinkbridge: swarm_id and child_swarm_id are required for prune")
	}
	rec, hasRec := h.getChildRecord(childSwarmID)
	if !hasRec || rec.Direction != "inbound" || rec.ParentPeerNumber == "" || rec.ParentPeerNumber != meta.PeerNumber || rec.ParentSwarmID != swarmID {
		return fmt.Errorf("comlinkbridge: peer %.16s unauthorized to prune child swarm %q (no matching inbound remote child record)", meta.PeerNumber, childSwarmID)
	}
	snap, ok := h.swarms.GetSwarm(childSwarmID)
	if !ok || snap == nil || snap.Lineage == nil || snap.Lineage.DelegationGrant == nil {
		return fmt.Errorf("comlinkbridge: child swarm %q not found or lacks DelegationGrant lineage", childSwarmID)
	}
	if snap.Lineage.ParentSwarmID != swarmID {
		return fmt.Errorf("comlinkbridge: prune parent mismatch: got %q want %q", swarmID, snap.Lineage.ParentSwarmID)
	}
	if snap.Lineage.RemoteParentPeer == "" || snap.Lineage.RemoteParentPeer != meta.PeerNumber {
		return fmt.Errorf("comlinkbridge: peer %.16s does not own remote child %q", meta.PeerNumber, childSwarmID)
	}

	if _, err := h.swarms.PruneChildSwarm(ctx, snap.CoordinatorConvID, childSwarmID, reason, true); err != nil {
		return err
	}
	rec.Status = "pruned"
	h.upsertChildRecord(rec)
	return nil
}

// HandleBlackboardPromote processes an inbound blackboard_promote frame fail-closed,
// requiring a persisted outbound RemoteChildRecord binding childSwarmID to meta.PeerNumber
// and parentSwarmID before appending to parentSwarmID's blackboard.
func (h *InboundDaemonHandler) HandleBlackboardPromote(ctx context.Context, meta InboundMessageContext, swarmID string, entryRaw json.RawMessage) error {
	if meta.ProtoVersion == ComlinkProtoV1 {
		return ErrRemoteParentUnsupported
	}
	if meta.ProtoVersion != ComlinkProtoV2 {
		return fmt.Errorf("comlinkbridge: blackboard_promote requires protocol v2 (got %d)", meta.ProtoVersion)
	}
	swarmID = strings.TrimSpace(swarmID)
	if swarmID == "" || strings.TrimSpace(meta.PeerNumber) == "" {
		return errors.New("comlinkbridge: blackboard_promote requires swarm_id and authenticated peer_number")
	}
	var entry swarm.BlackboardEntry
	if err := json.Unmarshal(entryRaw, &entry); err != nil {
		return fmt.Errorf("comlinkbridge: decode blackboard_promote entry: %w", err)
	}
	childSwarmID := strings.TrimSpace(meta.ChildSwarmID)
	if childSwarmID == "" {
		if idx := strings.IndexByte(entry.ID, ':'); idx > 0 {
			childSwarmID = entry.ID[:idx]
		}
	}
	if childSwarmID == "" {
		if idx := strings.LastIndexByte(entry.Author, '@'); idx >= 0 && idx+1 < len(entry.Author) {
			childSwarmID = entry.Author[idx+1:]
		}
	}
	if childSwarmID == "" {
		return errors.New("comlinkbridge: blackboard_promote missing child_swarm_id")
	}
	rec, hasRec := h.getChildRecord(childSwarmID)
	if !hasRec || rec.Direction != "outbound" || rec.ChildPeerNumber == "" || rec.ChildPeerNumber != meta.PeerNumber || rec.ParentSwarmID == "" || rec.ParentSwarmID != swarmID {
		return fmt.Errorf("comlinkbridge: peer %.16s unauthorized to promote blackboard for child %q", meta.PeerNumber, childSwarmID)
	}
	_, err := h.swarms.ReceiveRemoteBlackboardPromote(swarmID, childSwarmID, entry)
	return err
}

// HandleChildRollupReturn verifies fail-closed that childSwarmID is an outbound remote
// child owned by meta.PeerNumber (matching swarmID and ParentTaskName), checks the
// gzipped RemoteChildProofArchive SHA-256, applies any reverse git_bundle/git_ref
// CodeSyncSpec, and invokes AttachRemoteChildRollup so parent VerifySwarmTree passes
// 100% offline.
func (h *InboundDaemonHandler) HandleChildRollupReturn(
	ctx context.Context,
	meta InboundMessageContext,
	swarmID, parentTaskName, childSwarmID string,
	rollupRaw json.RawMessage,
	proofArchive []byte,
	codeSync *CodeSyncSpec,
) error {
	if meta.ProtoVersion == ComlinkProtoV1 {
		return ErrRemoteParentUnsupported
	}
	if meta.ProtoVersion != ComlinkProtoV2 {
		return fmt.Errorf("comlinkbridge: child_rollup_return requires protocol v2 (got %d)", meta.ProtoVersion)
	}
	if strings.TrimSpace(meta.PeerNumber) == "" || strings.TrimSpace(swarmID) == "" || strings.TrimSpace(parentTaskName) == "" || strings.TrimSpace(childSwarmID) == "" {
		return errors.New("comlinkbridge: child_rollup_return missing peer_number, swarm_id, parent_task_name, or child_swarm_id")
	}
	rec, hasRec := h.getChildRecord(childSwarmID)
	if !hasRec || rec.Direction != "outbound" || rec.ChildPeerNumber == "" || rec.ChildPeerNumber != meta.PeerNumber || rec.ParentSwarmID == "" || rec.ParentSwarmID != swarmID {
		return fmt.Errorf("comlinkbridge: peer %.16s unauthorized to return rollup for child %q", meta.PeerNumber, childSwarmID)
	}
	if rec.ParentTaskName != "" && rec.ParentTaskName != parentTaskName {
		return fmt.Errorf("comlinkbridge: rollup parent_task_name mismatch %q != %q", parentTaskName, rec.ParentTaskName)
	}
	if len(proofArchive) == 0 {
		return fmt.Errorf("comlinkbridge: child_rollup_return for %s missing RemoteChildProofArchive payload", childSwarmID)
	}
	if meta.ProofArchiveSHA256 != "" {
		sum := sha256.Sum256(proofArchive)
		gotSHA := hex.EncodeToString(sum[:])
		if gotSHA != meta.ProofArchiveSHA256 {
			return fmt.Errorf("comlinkbridge: proof archive sha256 %s != %s", gotSHA, meta.ProofArchiveSHA256)
		}
	}
	if codeSync != nil && codeSync.Mode != "" && codeSync.Mode != CodeSyncModeNone {
		repoDir := h.resolveRepoDir(swarmID, parentTaskName, childSwarmID, "", codeSync)
		if err := h.applyCodeSyncSpec(ctx, meta.PeerNumber, repoDir, childSwarmID, parentTaskName, 1, codeSync); err != nil {
			return fmt.Errorf("comlinkbridge: apply reverse code_sync: %w", err)
		}
	}

	if _, _, err := h.swarms.AttachRemoteChildRollup(swarmID, parentTaskName, childSwarmID, rollupRaw, proofArchive); err != nil {
		return err
	}
	rec.Status = "completed"
	h.upsertChildRecord(rec)
	return nil
}

// CompleteAndReturnRemoteChild finishes childSwarmID (if still active), exports its
// signed ChildSwarmProofRollup + gzipped RemoteChildProofArchive + referenced output
// artifacts + optional reverse git_bundle/git_ref, and streams them to the parent peer.
func (h *InboundDaemonHandler) CompleteAndReturnRemoteChild(
	ctx context.Context,
	childSwarmID string,
	status string,
	codeSyncReq *PrepareCodeSyncRequest,
) error {
	if h == nil || h.swarms == nil || h.fed == nil {
		return errors.New("comlinkbridge: daemon handler not fully initialized")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !h.acquireReturning(childSwarmID) {
		return nil
	}
	defer h.releaseReturning(childSwarmID)

	snap, ok := h.swarms.GetSwarm(childSwarmID)
	if !ok || snap == nil {
		return fmt.Errorf("comlinkbridge: child swarm %q not found", childSwarmID)
	}
	if snap.Status == swarm.SwarmStatusActive {
		if status == "" {
			status = swarm.SwarmStatusCompleted
		}
		var err error
		snap, err = h.swarms.FinishSwarmWithOptions(ctx, childSwarmID, snap.CoordinatorConvID, status, true)
		if err != nil {
			return fmt.Errorf("finish remote child swarm %q: %w", childSwarmID, err)
		}
	}
	return h.returnRemoteChildRollupLocked(ctx, childSwarmID, codeSyncReq)
}

func (h *InboundDaemonHandler) acquireReturning(childSwarmID string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.returning[childSwarmID] {
		return false
	}
	h.returning[childSwarmID] = true
	return true
}

func (h *InboundDaemonHandler) releaseReturning(childSwarmID string) {
	h.mu.Lock()
	delete(h.returning, childSwarmID)
	h.mu.Unlock()
}

// ReturnRemoteChildRollup exports and streams a terminal child swarm's
// RemoteChildProofArchive, referenced output artifacts, optional reverse code sync,
// and signed ChildSwarmProofRollup to its parent Comlink peer.
func (h *InboundDaemonHandler) ReturnRemoteChildRollup(
	ctx context.Context,
	childSwarmID string,
	codeSyncReq *PrepareCodeSyncRequest,
) error {
	if h == nil || h.swarms == nil || h.fed == nil {
		return errors.New("comlinkbridge: daemon handler not fully initialized")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !h.acquireReturning(childSwarmID) {
		return nil
	}
	defer h.releaseReturning(childSwarmID)
	return h.returnRemoteChildRollupLocked(ctx, childSwarmID, codeSyncReq)
}

func (h *InboundDaemonHandler) returnRemoteChildRollupLocked(
	ctx context.Context,
	childSwarmID string,
	codeSyncReq *PrepareCodeSyncRequest,
) error {

	rec, hasRec := h.getChildRecord(childSwarmID)
	if hasRec && rec.Status == "returned" {
		return nil
	}

	snap, ok := h.swarms.GetSwarm(childSwarmID)
	if !ok || snap == nil || snap.Lineage == nil {
		return fmt.Errorf("comlinkbridge: child swarm %q or lineage not found", childSwarmID)
	}
	if snap.Status == swarm.SwarmStatusActive {
		return fmt.Errorf("comlinkbridge: child swarm %q is still active", childSwarmID)
	}
	parentPeer := strings.TrimSpace(snap.Lineage.RemoteParentPeer)
	if parentPeer == "" && hasRec {
		parentPeer = rec.ParentPeerNumber
	}
	if parentPeer == "" {
		return fmt.Errorf("comlinkbridge: remote parent peer unknown for child swarm %q", childSwarmID)
	}
	parentSwarmID := snap.Lineage.ParentSwarmID
	parentTaskName := snap.Lineage.ParentTaskName
	if parentTaskName == "" && hasRec {
		parentTaskName = rec.ParentTaskName
	}

	rollupJSON, archiveGzip, _, err := h.swarms.ExportRemoteChildProofBundle(childSwarmID)
	if err != nil {
		return err
	}

	// Collect referenced output artifacts from finalized child tasks (bounded by maxTransferBytes).
	var extraArts []OutboundArtifactTransfer
	seenDigest := make(map[string]bool)
	for _, tn := range snap.TaskOrder {
		t := snap.Tasks[tn]
		if t == nil || t.Result == nil {
			continue
		}
		for _, art := range t.Result.Artifacts {
			if art.Digest == "" || seenDigest[art.Digest] {
				continue
			}
			seenDigest[art.Digest] = true
			if data, gErr := h.swarms.GetArtifact(childSwarmID, art.Digest); gErr == nil && len(data) > 0 && int64(len(data)) <= h.maxTransferBytes {
				extraArts = append(extraArts, OutboundArtifactTransfer{
					Kind:    ChunkKindArtifact,
					Payload: data,
				})
			}
		}
	}

	// Optional reverse git_bundle / git_ref sync.
	var preparedCS *PreparedCodeSync
	if codeSyncReq != nil && codeSyncReq.Mode != "" && codeSyncReq.Mode != CodeSyncModeNone {
		req := *codeSyncReq
		if req.Direction == "" {
			req.Direction = CodeSyncDirectionOut
		}
		if req.SwarmID == "" {
			req.SwarmID = childSwarmID
		}
		if req.TaskName == "" {
			req.TaskName = nonEmptyString(parentTaskName, "child_return")
		}
		if req.Generation <= 0 {
			req.Generation = max(int(snap.Lineage.ParentGeneration), 1)
		}
		if len(req.PeerTips) == 0 && hasRec && rec.CodeSyncBaseSHA != "" {
			req.PeerTips = []string{rec.CodeSyncBaseSHA}
		}
		preparedCS, err = PrepareCodeSync(ctx, req)
		if err != nil {
			return fmt.Errorf("prepare reverse code sync: %w", err)
		}
	} else if hasRec && rec.CodeSyncMode != "" && rec.CodeSyncMode != CodeSyncModeNone && rec.CodeSyncRepoDir != "" && rec.CodeSyncBaseSHA != "" {
		preparedCS, err = PrepareCodeSync(ctx, PrepareCodeSyncRequest{
			Mode:           rec.CodeSyncMode,
			RepoDir:        rec.CodeSyncRepoDir,
			SwarmID:        childSwarmID,
			TaskName:       nonEmptyString(parentTaskName, "child_return"),
			Generation:     max(int(snap.Lineage.ParentGeneration), 1),
			Direction:      CodeSyncDirectionOut,
			PeerTips:       []string{rec.CodeSyncBaseSHA},
			MaxBundleBytes: h.maxTransferBytes,
			LocalGitRemote: h.gitRemote,
		})
		if err != nil {
			return fmt.Errorf("prepare default reverse code sync: %w", err)
		}
	}

	if err := h.fed.ReturnChildRollupWithSync(ctx, parentPeer, parentSwarmID, parentTaskName, childSwarmID, rollupJSON, archiveGzip, preparedCS, extraArts...); err != nil {
		return err
	}
	if hasRec {
		rec.Status = "returned"
		h.upsertChildRecord(rec)
	}
	return nil
}

func (h *InboundDaemonHandler) pollCompletedInboundChildren(ctx context.Context) int {
	h.watchPollCount.Add(1)
	recs := h.listChildRecords()
	activeRemaining := 0
	for _, rec := range recs {
		if rec.Direction != "inbound" || rec.Status != "active" {
			continue
		}
		snap, ok := h.swarms.GetSwarm(rec.ChildSwarmID)
		if !ok || snap == nil || snap.Status == swarm.SwarmStatusActive {
			activeRemaining++
			continue
		}
		if err := h.ReturnRemoteChildRollup(ctx, rec.ChildSwarmID, nil); err != nil {
			activeRemaining++
			log.Printf("[comlinkbridge/daemon_handler] auto-return remote child %s failed: %v", rec.ChildSwarmID, err)
		}
	}
	return activeRemaining
}
