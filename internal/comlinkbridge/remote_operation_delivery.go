package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/pactum"
	"log"
	"net/url"
	"path/filepath"
	"strings"
	"time"
)

// remoteDelivery is the transport boundary: route snapshots and delivery commands
// reveal neither mutable circuit maps nor a FederationBridge backpointer.
type remoteDelivery interface {
	memberRoute(string, *swarm.MemberRecord, bool) (operationRoute, error)
	returnRoute(context.Context, string, bool) (operationRoute, *HostCapacity, *bool, error)
	deliverOperation(context.Context, operationRoute, remoteOpMessage, []byte) error
	recordDispatchAndReserve(RemoteDispatchRecord) bool
	reserveRemoteSlot(string, string, time.Time)
	resolvePeerCircuit(context.Context, string) (string, int, error)
	sendV2RawOp(context.Context, string, remoteOpMessage, bool) error
	ProbeRepoHeadsWithURIs(context.Context, string, string, []string) ([]string, error)
	SendTransfer(context.Context, string, string, string, string, string, []byte) (string, string, error)
	peerSupportsROCommitSync(string) bool
	syncCommittedRepoToPeerSingleFlight(context.Context, string, string, string, string, int, string, string, string, []string, bool, bool) (CodeSyncSpec, string, func(error), error)
}

type repoProbeStatusProvider interface {
	ProbeRepoHeadsStatusWithURIs(context.Context, string, string, []string) (RepoSyncProbeResult, error)
	coldBootstrapSendEnabled() bool
}

func (f *RemoteOperations) probeRepoHeadsForForwardSync(ctx context.Context, peerNum, repoFP string, probeURIs []string) (res RepoSyncProbeResult, explicitMiss, allowSeed bool, err error) {
	if sp, ok := f.delivery.(repoProbeStatusProvider); ok {
		res, err = sp.ProbeRepoHeadsStatusWithURIs(ctx, peerNum, repoFP, probeURIs)
		if err != nil {
			return RepoSyncProbeResult{}, false, false, err
		}
		explicitMiss = res.RepoMissing && len(res.Tips) == 0
		allowSeed = explicitMiss && sp.coldBootstrapSendEnabled()
		return res, explicitMiss, allowSeed, nil
	}
	tips, err := f.delivery.ProbeRepoHeadsWithURIs(ctx, peerNum, repoFP, probeURIs)
	if err != nil {
		return RepoSyncProbeResult{}, false, false, err
	}
	return RepoSyncProbeResult{Tips: tips}, false, false, nil
}

type packetMeshCapabilityProvider interface {
	peerSupportsPacketMesh(peerNum string) bool
}

type packetMeshFetcherProvider interface {
	PacketMeshFetcher() PacketMeshFetcher
}

type pactumDispatchProvider interface {
	PactumBoundary() *CircuitPactumBoundary
	LocalPactumPolicy() *pactum.Policy
	LocalPactumKeypair(partyID string) (pactum.Keypair, error)
	PeerPactumPinnedKeys(peerNum, localPartyID, peerPartyID string) (map[string]string, error)
}

func (f *RemoteOperations) tryPublishPacketMeshArtifact(
	ctx context.Context,
	peerNum, swarmID, taskID string,
	generation uint64,
	kind PacketKind,
	finalSummary string,
	payload []byte,
) (*RemoteArtifactPacketRef, bool, error) {
	if f == nil || f.delivery == nil {
		return nil, false, nil
	}
	capProv, hasCap := f.delivery.(packetMeshCapabilityProvider)
	if !hasCap || !capProv.peerSupportsPacketMesh(peerNum) {
		return nil, false, nil
	}
	fetchProv, hasFetcher := f.delivery.(packetMeshFetcherProvider)
	if !hasFetcher {
		return nil, false, nil
	}
	fetcher := fetchProv.PacketMeshFetcher()
	if fetcher == nil {
		return nil, false, nil
	}
	priv, pub, authorID, err := resolveReviewOverflowSigningKey(f.delivery)
	if err != nil {
		return nil, true, err
	}
	ref, err := PublishRemoteArtifactPacket(ctx, PublishRemoteArtifactPacketRequest{
		Fetcher:      fetcher,
		SwarmID:      swarmID,
		TaskID:       taskID,
		Generation:   generation,
		Kind:         kind,
		FinalSummary: finalSummary,
		AuthorID:     authorID,
		AuthorPriv:   priv,
		AuthorPub:    pub,
		Payload:      payload,
		MaxBytes:     f.maxTransferBytes,
		Peers:        []string{peerNum},
	})
	if err != nil {
		return nil, true, err
	}
	return &ref, true, nil
}

func (f *RemoteOperations) attachOversizedArtifact(
	ctx context.Context,
	peerNum, swarmID, memberName, taskName string,
	generation uint64,
	kind PacketKind,
	finalSummary string,
	artifactBytes []byte,
	op *remoteOpMessage,
) error {
	if op == nil {
		return errors.New("comlinkbridge: nil remote op")
	}
	ref, usedMesh, err := f.tryPublishPacketMeshArtifact(ctx, peerNum, swarmID, taskName, generation, kind, finalSummary, artifactBytes)
	if err != nil {
		return err
	}
	if usedMesh {
		op.ArtifactPacketRef = ref
		op.ArtifactSHA256 = ref.TotalSHA256
		return nil
	}
	if kind == PacketKindReview {
		return ErrFrameTooLarge
	}
	transferID, totalSHA, err := f.delivery.SendTransfer(ctx, peerNum, swarmID, memberName, taskName, ChunkKindArtifact, artifactBytes)
	if err != nil {
		return err
	}
	op.ArtifactTransferID = transferID
	op.ArtifactSHA256 = totalSHA
	return nil
}

func (f *RemoteOperations) prepareTaskForwardCodeSync(
	ctx context.Context,
	peerNum, swarmID, normMem string,
	task *swarm.TaskRecord,
	wsURIs []string,
	peerSupportsGitRef bool,
) (*CodeSyncSpec, string, []CodeSyncSpec, map[string]string, error) {
	peerSupportsROSync := false
	if f != nil && f.delivery != nil {
		peerSupportsROSync = f.delivery.peerSupportsROCommitSync(peerNum)
	}
	primary, primarySHA, specs, shaMap, rel, err := f.prepareTaskForwardCodeSyncWithRelease(ctx, peerNum, swarmID, normMem, task, wsURIs, peerSupportsGitRef, peerSupportsROSync)
	if rel != nil {
		rel(err)
	}
	return primary, primarySHA, specs, shaMap, err
}

func (f *RemoteOperations) prepareTaskForwardCodeSyncWithRelease(
	ctx context.Context,
	peerNum, swarmID, normMem string,
	task *swarm.TaskRecord,
	wsURIs []string,
	peerSupportsGitRef, peerSupportsROSync bool,
) (*CodeSyncSpec, string, []CodeSyncSpec, map[string]string, func(error), error) {
	if f == nil || task == nil {
		return nil, "", nil, nil, nil, nil
	}
	repos, repoErr := resolveTaskLocalGitReposFromURIs(ctx, wsURIs, task.OwnedPaths, task.ReadPaths)
	if repoErr != nil {
		return nil, "", nil, nil, nil, repoErr
	}
	if len(repos) == 0 {
		return nil, "", nil, nil, nil, nil
	}
	gen := int(task.Generation)
	if gen <= 0 {
		gen = 1
	}

	var specs []CodeSyncSpec
	var shaMap map[string]string
	var releases []func(error)
	firstWritableIdx := -1
	abortReleases := func(err error) {
		if rel := combineReleaseFuncs(releases); rel != nil {
			rel(err)
		}
	}

	stampRepoSpec := func(spec *CodeSyncSpec, repo resolvedGitRepo) {
		if spec.RepoFingerprint == "" {
			spec.RepoFingerprint = repo.fp
		}
		if repo.fromMultiRepoParent {
			spec.FromMultiRepoParent = true
			if spec.ChildRepoPrefix == "" {
				spec.ChildRepoPrefix = repo.childPrefix
			}
		}
	}

	for _, repo := range repos {
		repoOwned := task.OwnedPaths
		probeURIs := wsURIs
		if repo.fromMultiRepoParent {
			repoOwned = repo.scopedPaths
			probeURIs = append([]string{(&url.URL{Scheme: "file", Path: filepath.ToSlash(repo.dir)}).String()}, wsURIs...)
		}
		repoReadOnly := task.ReadOnly || (repo.fromMultiRepoParent && len(repoOwned) == 0)
		isWritableRepo := !repoReadOnly && len(repoOwned) > 0
		needsScopedSnapshot := len(repoOwned) > 0 && (len(repos) == 1 || repo.fromMultiRepoParent || repoHasOwnedPathCandidate(repo.dir, repoOwned))
		var (
			priorCand        *PriorOutSeed
			priorSeedErr     error
			priorSeedChecked bool
		)
		if !repoReadOnly && gen > 1 && !needsScopedSnapshot && !f.autoCheckpointWorkspace {
			priorCand, priorSeedErr = ResolvePriorCleanOutRef(ctx, repo.dir, swarmID, task.Name, gen)
			priorSeedChecked = true
		}
		if repoReadOnly || (!needsScopedSnapshot && !f.autoCheckpointWorkspace && (gen <= 1 || (priorSeedErr == nil && priorCand == nil))) {
			if !repoReadOnly {
				dirty, dErr := IsWorktreeDirty(ctx, repo.dir)
				if dErr != nil {
					abortReleases(dErr)
					return nil, "", nil, nil, nil, fmt.Errorf("comlinkbridge: task_dispatch check dirty worktree for repo %s (%s): %w", repo.dir, repo.fp, dErr)
				}
				if dirty {
					abortReleases(ErrDirtyWorktree)
					return nil, "", nil, nil, nil, fmt.Errorf("comlinkbridge: task_dispatch PrepareCodeSync failed for %s (%s): %w", repo.dir, repo.fp, ErrDirtyWorktree)
				}
			}
			headSHA, hErr := resolveCommitSHA(ctx, repo.dir, "HEAD")
			if hErr != nil {
				abortReleases(hErr)
				return nil, "", nil, nil, nil, fmt.Errorf("comlinkbridge: task_dispatch resolve HEAD for repo %s (%s): %w", repo.dir, repo.fp, hErr)
			}
			specCopy, totalSHA, rel, sErr := f.delivery.syncCommittedRepoToPeerSingleFlight(
				ctx, peerNum, swarmID, normMem, task.Name, gen,
				repo.dir, repo.fp, headSHA, probeURIs, peerSupportsGitRef, peerSupportsROSync,
			)
			if sErr != nil {
				abortReleases(sErr)
				return nil, "", nil, nil, nil, sErr
			}
			if rel != nil {
				releases = append(releases, rel)
			}
			if specCopy.Mode == "" || specCopy.Mode == CodeSyncModeNone {
				continue
			}
			stampRepoSpec(&specCopy, repo)
			if specCopy.TransferID != "" && totalSHA != "" {
				if shaMap == nil {
					shaMap = make(map[string]string, len(repos))
				}
				shaMap[specCopy.TransferID] = totalSHA
			}
			if isWritableRepo && firstWritableIdx < 0 {
				firstWritableIdx = len(specs)
			}
			specs = append(specs, specCopy)
			continue
		}

		probeCtx, probeCancel := context.WithTimeout(ctx, defaultRepoSyncProbeTimeout)
		probeRes, explicitMiss, allowSeed, probeErr := f.probeRepoHeadsForForwardSync(probeCtx, peerNum, repo.fp, probeURIs)
		probeCancel()
		if probeErr != nil {
			abortReleases(probeErr)
			return nil, "", nil, nil, nil, fmt.Errorf("comlinkbridge: task_dispatch repo_sync_probe failed for %s (%s): %w", repo.dir, repo.fp, probeErr)
		}
		prepReq := PrepareCodeSyncRequest{
			Mode:                     CodeSyncModeGitBundle,
			RepoDir:                  repo.dir,
			SwarmID:                  swarmID,
			TaskName:                 task.Name,
			Generation:               gen,
			Direction:                CodeSyncDirectionIn,
			PeerTips:                 probeRes.Tips,
			MaxBundleBytes:           f.maxTransferBytes,
			PeerSupportsGitRefRemote: peerSupportsGitRef && !allowSeed,
			DisableGitRefFallback:    allowSeed,
			AllowFullSeed:            allowSeed,
		}

		// Gen+1 rework: seed the remote worktree from the newest prior clean deliverable
		// refs/nectere/<swarm>/<task>/g<prev>/out (TargetRev = prevOutRef) instead of base HEAD,
		// so the worker patches the previous attempt incrementally rather than rewriting it.
		// TargetRev bundles that exact commit and leaves parent HEAD/.git/index untouched.
		var prepared *PreparedCodeSync
		var prepErr error
		var seed *PriorOutSeed
		if gen > 1 {
			cand, seedErr := priorCand, priorSeedErr
			if !priorSeedChecked {
				cand, seedErr = ResolvePriorCleanOutRef(ctx, repo.dir, swarmID, task.Name, gen)
			}
			if seedErr != nil {
				log.Printf("[comlinkbridge/federation] task_dispatch gen+1 seed lookup failed (swarm=%s task=%s gen=%d repo=%s): %v; using base HEAD",
					swarmID, task.Name, gen, repo.fp, seedErr)
			} else if cand != nil {
				seedReq := prepReq
				seedReq.TargetRev = cand.RefName
				seedReq.BaseSHA = resolveTrueBaseSHA(ctx, repo.dir, cand.CommitSHA)
				seedReq.AutoCheckpoint = false
				seeded, seededErr := PrepareCodeSync(ctx, seedReq)
				switch {
				case seededErr != nil:
					if ctx.Err() != nil {
						abortReleases(seededErr)
						return nil, "", nil, nil, nil, fmt.Errorf("comlinkbridge: task_dispatch PrepareCodeSync failed for %s (%s): %w", repo.dir, repo.fp, seededErr)
					}
					log.Printf("[comlinkbridge/federation] task_dispatch gen+1 seed from %s (%s) failed (swarm=%s task=%s gen=%d): %v; falling back to base HEAD",
						cand.RefName, shortSeedSHA(cand.CommitSHA), swarmID, task.Name, gen, seededErr)
				case seeded == nil || seeded.Spec.Mode == "" || seeded.Spec.Mode == CodeSyncModeNone || seeded.Spec.CommitSHA != cand.CommitSHA:
					log.Printf("[comlinkbridge/federation] task_dispatch gen+1 seed from %s (%s) produced no matching sync (swarm=%s task=%s gen=%d); falling back to base HEAD",
						cand.RefName, shortSeedSHA(cand.CommitSHA), swarmID, task.Name, gen)
				default:
					prepared, seed = seeded, cand
					log.Printf("[comlinkbridge/federation] task_dispatch gen=%d seeded from g%d/out (%s) (swarm=%s task=%s repo=%s)",
						gen, cand.Generation, shortSeedSHA(cand.CommitSHA), swarmID, task.Name, repo.fp)
				}
			}
		}
		if seed == nil {
			// Gen 1, or no prior clean out ref: base HEAD (+ optional ephemeral scoped snapshot).
			prepReq.BaseSHA = resolveTrueBaseSHA(ctx, repo.dir, "")
			switch {
			case len(repoOwned) > 0 && (len(repos) == 1 || repo.fromMultiRepoParent || repoHasOwnedPathCandidate(repo.dir, repoOwned)):
				// ScopedPaths uses worktree.BuildScopedSnapshotCommit (ephemeral temp GIT_INDEX_FILE + commit-tree),
				// NEVER mutating parent HEAD or .git/index.
				prepReq.ScopedPaths = append([]string(nil), repoOwned...)
				prepReq.AutoCheckpoint = true
			case f.autoCheckpointWorkspace:
				// Opt-in whole-workspace ephemeral snapshot (still leaves parent HEAD and .git/index untouched).
				prepReq.ScopedPaths = []string{"."}
				prepReq.AutoCheckpoint = true
			default:
				prepReq.AutoCheckpoint = false
			}
			prepared, prepErr = PrepareCodeSync(ctx, prepReq)
		}
		if prepErr != nil {
			if explicitMiss && !allowSeed && errors.Is(prepErr, ErrNoCommonGitBase) {
				prepErr = fmt.Errorf("%w (peer authorized cold bootstrap; set %s=1 on sender to export a full seed)", prepErr, EnvComlinkColdBootstrapSend)
			}
			abortReleases(prepErr)
			return nil, "", nil, nil, nil, fmt.Errorf("comlinkbridge: task_dispatch PrepareCodeSync failed for %s (%s): %w", repo.dir, repo.fp, prepErr)
		}
		if prepared == nil || prepared.Spec.Mode == "" || prepared.Spec.Mode == CodeSyncModeNone {
			continue
		}
		specCopy := prepared.Spec
		stampRepoSpec(&specCopy, repo)
		if seed != nil {
			// Seed provenance travels on the spec so the remote host can tell the worker its
			// worktree is pre-seeded from g<prev>/out (validated by ValidateCodeSyncSeed).
			specCopy.SeedRef = seed.RefName
			specCopy.SeedGeneration = seed.Generation
		}
		if len(prepared.BundleBytes) > 0 {
			xferID, totalSHA, sErr := f.delivery.SendTransfer(ctx, peerNum, swarmID, normMem, task.Name, ChunkKindGitBundle, prepared.BundleBytes)
			if sErr != nil {
				abortReleases(sErr)
				return nil, "", nil, nil, nil, fmt.Errorf("comlinkbridge: task_dispatch SendTransfer(git_bundle) failed for %s (%s): %w", repo.dir, repo.fp, sErr)
			}
			specCopy.TransferID = xferID
			if totalSHA != "" {
				if shaMap == nil {
					shaMap = make(map[string]string, len(repos))
				}
				shaMap[xferID] = totalSHA
			}
		}
		if isWritableRepo && firstWritableIdx < 0 {
			firstWritableIdx = len(specs)
		}
		specs = append(specs, specCopy)
	}
	if len(specs) == 0 {
		abortReleases(nil)
		return nil, "", nil, nil, nil, nil
	}
	if firstWritableIdx > 0 {
		specs[0], specs[firstWritableIdx] = specs[firstWritableIdx], specs[0]
	}
	primary := specs[0]
	var primarySHA string
	if primary.TransferID != "" && shaMap != nil {
		primarySHA = shaMap[primary.TransferID]
	}
	return &primary, primarySHA, specs, shaMap, combineReleaseFuncs(releases), nil
}

// DispatchRemoteTask delivers task instructions over the peer's hostCircuit
// via fail-closed SayFrame (chunking if >56000 B).
func (f *RemoteOperations) DispatchRemoteTask(ctx context.Context, swarmID string, mem *swarm.MemberRecord, task *swarm.TaskRecord, witnessNames []string) error {
	return f.DispatchRemoteTaskWithNotes(ctx, swarmID, mem, task, witnessNames, "")
}

// DispatchRemoteTaskWithNotes optionally prepares and streams forward CodeSync
// (Direction="in") over the peer's hostCircuit without mutating parent
// HEAD/.git/index, and delivers task instructions + rework notes.
func (f *RemoteOperations) DispatchRemoteTaskWithNotes(ctx context.Context, swarmID string, mem *swarm.MemberRecord, task *swarm.TaskRecord, witnessNames []string, reworkNotes string) (retErr error) {
	if f == nil || mem == nil || task == nil {
		return nil
	}
	route, err := f.delivery.memberRoute(swarmID, mem, false)
	if err != nil {
		return err
	}
	normMem := normalizeMember(mem.Name)

	wsURIs, swarmPermPolicy := f.swarmMetadata(swarmID)
	costTier := task.CostTier
	if costTier == "" {
		costTier = mem.CostTier
	}
	permPolicy := mem.PermissionPolicy
	if permPolicy == "" {
		permPolicy = swarmPermPolicy
	}

	op := remoteOpMessage{
		NectereOp:          OpTaskDispatch,
		ProtoVersion:       route.protoVersion,
		MsgID:              newMsgID(),
		SwarmID:            swarmID,
		MemberName:         normMem,
		TaskName:           task.Name,
		TaskID:             task.TaskID,
		Generation:         task.Generation,
		SpecRevision:       task.SpecRevision,
		Purpose:            task.Purpose,
		AcceptanceCriteria: task.AcceptanceCriteria,
		Outputs:            append([]string(nil), task.Outputs...),
		DissentPolicy:      task.DissentPolicy,
		Witnesses:          append([]string(nil), witnessNames...),
		Brief:              mem.Brief,
		Agent:              mem.Agent,
		ModelRequested:     mem.ModelRequested,
		ModelEnum:          mem.ModelEnum,
		ModelLabel:         mem.ModelLabel,
		CostTier:           costTier,
		PermissionPolicy:   permPolicy,
		WorkspaceURIs:      wsURIs,
		OwnedPaths:         append([]string(nil), task.OwnedPaths...),
		ReadPaths:          append([]string(nil), task.ReadPaths...),
		ReadOnly:           task.ReadOnly,
		ReworkNotes:        strings.TrimSpace(reworkNotes),
	}
	return f.dispatchRemoteTaskOp(ctx, swarmID, normMem, route, mem, task, witnessNames, wsURIs, costTier, op)
}

func (f *RemoteOperations) dispatchRemoteTaskOp(
	ctx context.Context,
	swarmID, normMem string,
	route operationRoute,
	mem *swarm.MemberRecord,
	task *swarm.TaskRecord,
	witnessNames, wsURIs []string,
	costTier string,
	op remoteOpMessage,
) (retErr error) {
	if _, elErr := prepareAndValidateOutboundEligibility(&op, route, mem, task, costTier, false); elErr != nil {
		return elErr
	}
	peerNum, canSendNow, protoVer, peerSupportsGitRef, peerSupportsROSync := route.peerNumber, route.canSendNow, route.protoVersion, route.supportsGitRef, route.supportsROCommitSync

	var codeSyncSpec *CodeSyncSpec
	var codeSyncSHA string
	var codeSyncs []CodeSyncSpec
	var codeSyncSHAs map[string]string
	var releaseSync func(error)
	defer func() {
		if releaseSync != nil {
			releaseSync(retErr)
		}
	}()
	if canSendNow && protoVer == ComlinkProtoV2 {
		var csErr error
		codeSyncSpec, codeSyncSHA, codeSyncs, codeSyncSHAs, releaseSync, csErr = f.prepareTaskForwardCodeSyncWithRelease(ctx, peerNum, swarmID, normMem, task, wsURIs, peerSupportsGitRef, peerSupportsROSync)
		if csErr != nil {
			return csErr
		}
	}

	var (
		pactumDigest    string
		pactumRev       int
		pactumAmendment *pactum.Agreement
	)
	if prov, ok := f.delivery.(pactumDispatchProvider); ok {
		if boundary := prov.PactumBoundary(); boundary != nil {
			if active := boundary.CachedAgreement(peerNum); active != nil {
				localPol := prov.LocalPactumPolicy()
				localPartyID := ""
				if localPol != nil {
					localPartyID = localPol.PartyID
				} else if kp, kErr := prov.LocalPactumKeypair(""); kErr == nil {
					localPartyID = kp.PartyID
				}
				var basePol pactum.Policy
				if localPol != nil {
					basePol = *localPol
				} else {
					basePol = policyFromAgreedTerms(localPartyID, active.Terms)
				}
				taskPol := NarrowPolicyForTask(basePol, task, len(witnessNames))
				if PolicyCoveredByTerms(taskPol, active.Terms) {
					pactumDigest = active.AgreementDigest
					pactumRev = active.Revision
				} else {
					localKey, kErr := prov.LocalPactumKeypair(taskPol.PartyID)
					if kErr != nil {
						return kErr
					}
					peerPartyID := otherAgreementParty(active.Terms.Parties, taskPol.PartyID)
					pinnedKeys, pErr := prov.PeerPactumPinnedKeys(peerNum, taskPol.PartyID, peerPartyID)
					if pErr != nil {
						return pErr
					}
					amended, aErr := boundary.EnsureAttenuatedAgreement(ctx, peerNum, active, taskPol, localKey, pinnedKeys[peerPartyID])
					if aErr != nil {
						return aErr
					}
					pactumAmendment = amended
					pactumDigest = amended.AgreementDigest
					pactumRev = amended.Revision
				}
			}
		}
	}

	now := time.Now().UTC()
	rec := RemoteDispatchRecord{
		SwarmID:      swarmID,
		MemberName:   normMem,
		TaskName:     task.Name,
		Generation:   task.Generation,
		PeerNumber:   peerNum,
		DispatchedAt: now,
	}
	if !f.delivery.recordDispatchAndReserve(rec) {
		return fmt.Errorf("remote member @%s closed before dispatch", normMem)
	}

	op.CodeSync = codeSyncSpec
	op.CodeSyncSHA256 = codeSyncSHA
	op.CodeSyncs = codeSyncs
	op.CodeSyncSHA256s = codeSyncSHAs
	op.PactumAgreement = pactumAmendment
	op.PactumAgreementDigest = pactumDigest
	op.PactumRevision = pactumRev
	payload, err := json.Marshal(op)
	if err != nil {
		return err
	}

	return f.delivery.deliverOperation(ctx, route, op, payload)
}

func (f *RemoteOperations) prepareReviewForwardCodeSync(
	ctx context.Context,
	peerNum, swarmID, normMem string,
	task *swarm.TaskRecord,
	wsURIs []string,
	peerSupportsGitRef bool,
) (*CodeSyncSpec, string, []CodeSyncSpec, map[string]string, error) {
	peerSupportsROSync := false
	if f != nil && f.delivery != nil {
		peerSupportsROSync = f.delivery.peerSupportsROCommitSync(peerNum)
	}
	primary, primarySHA, specs, shaMap, rel, err := f.prepareReviewForwardCodeSyncWithRelease(ctx, peerNum, swarmID, normMem, task, wsURIs, peerSupportsGitRef, peerSupportsROSync)
	if rel != nil {
		rel(err)
	}
	return primary, primarySHA, specs, shaMap, err
}

// reviewCodeSyncMaxAttempts and reviewCodeSyncRetryBackoff bound the in-dispatch retry of
// transient review code_sync failures (repo_sync_probe timeouts, chunk transfer hiccups,
// transient git errors). The swarm layer retries the whole dispatch on top of this.
const reviewCodeSyncMaxAttempts = 3

func reviewCodeSyncRetryBackoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	return time.Duration(attempt*attempt) * 250 * time.Millisecond
}

// isPermanentReviewCodeSyncError reports failures that an immediate retry cannot fix.
func isPermanentReviewCodeSyncError(err error) bool {
	return errors.Is(err, ErrInvalidGitSpec) ||
		errors.Is(err, ErrBundleTooLarge) ||
		errors.Is(err, ErrNoCommonGitBase) ||
		errors.Is(err, ErrDirtyWorktree) ||
		errors.Is(err, ErrGitRefRemoteDisabled)
}

// resolveReviewDeliverableSHA returns the commit a witness must inspect for task generation
// gen in repoDir: refs/nectere/<swarm>/<task>/g<gen>/out, else the newest prior out ref
// (g<gen-1>..g1). It returns "" when the task has no remote worker deliverable commit.
func resolveReviewDeliverableSHA(ctx context.Context, repoDir, swarmID, taskName string, gen int) string {
	for g := gen; g >= 1; g-- {
		ref, rErr := BuildDisjointRefName(swarmID, taskName, g, CodeSyncDirectionOut)
		if rErr != nil || ref == "" {
			continue
		}
		if sha, shaErr := resolveCommitSHA(ctx, repoDir, ref); shaErr == nil && sha != "" {
			return sha
		}
	}
	return ""
}

// reviewDeliverableTargetSHA reports the deliverable commit (if any) that a review_request
// for task MUST carry code_sync for. It probes on a short detached context so an expired
// dispatch deadline can never be mistaken for "no deliverable".
func reviewDeliverableTargetSHA(ctx context.Context, swarmID string, task *swarm.TaskRecord, wsURIs []string) string {
	if task == nil || len(wsURIs) == 0 {
		return ""
	}
	if ctx == nil {
		ctx = context.Background()
	}
	probeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	repos, err := resolveTaskLocalGitReposFromURIs(probeCtx, wsURIs, task.OwnedPaths, task.ReadPaths)
	if err != nil {
		return ""
	}
	gen := int(task.Generation)
	if gen <= 0 {
		gen = 1
	}
	for _, repo := range repos {
		if sha := resolveReviewDeliverableSHA(probeCtx, repo.dir, swarmID, task.Name, gen); sha != "" {
			return sha
		}
	}
	return ""
}

// prepareReviewForwardCodeSyncWithRetry wraps prepareReviewForwardCodeSyncWithRelease with a
// bounded retry for transient failures so one flaky probe or chunk transfer never strips the
// deliverable from a witness review.
func (f *RemoteOperations) prepareReviewForwardCodeSyncWithRetry(
	ctx context.Context,
	peerNum, swarmID, normMem string,
	task *swarm.TaskRecord,
	wsURIs []string,
	peerSupportsGitRef, peerSupportsROSync bool,
) (*CodeSyncSpec, string, []CodeSyncSpec, map[string]string, func(error), error) {
	var lastErr error
	for attempt := 1; attempt <= reviewCodeSyncMaxAttempts; attempt++ {
		primary, primarySHA, specs, shaMap, rel, err := f.prepareReviewForwardCodeSyncWithRelease(ctx, peerNum, swarmID, normMem, task, wsURIs, peerSupportsGitRef, peerSupportsROSync)
		if err == nil {
			return primary, primarySHA, specs, shaMap, rel, nil
		}
		if rel != nil {
			rel(err)
		}
		lastErr = err
		if ctx.Err() != nil || isPermanentReviewCodeSyncError(err) || attempt == reviewCodeSyncMaxAttempts {
			break
		}
		taskName := ""
		if task != nil {
			taskName = task.Name
		}
		log.Printf("[comlinkbridge/federation] review_request code_sync attempt %d/%d failed (swarm=%s member=%s task=%s): %v; retrying",
			attempt, reviewCodeSyncMaxAttempts, swarmID, normMem, taskName, err)
		timer := time.NewTimer(reviewCodeSyncRetryBackoff(attempt))
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, "", nil, nil, nil, lastErr
		}
	}
	return nil, "", nil, nil, nil, lastErr
}

// reviewRouteOnlineWait / reviewRouteOnlinePoll bound how long DispatchRemoteReview waits for
// a not-yet-online v2 verifier circuit before refusing to queue a code-less review of an
// existing deliverable commit.
const (
	reviewRouteOnlineWait = 8 * time.Second
	reviewRouteOnlinePoll = 200 * time.Millisecond
)

// awaitReviewRouteOnline re-resolves the verifier route until it can send now (or stops being
// a v2 route), the wait elapses, or ctx is done, and returns the freshest route observed.
func (f *RemoteOperations) awaitReviewRouteOnline(ctx context.Context, swarmID string, mem *swarm.MemberRecord, route operationRoute) operationRoute {
	deadline := time.NewTimer(reviewRouteOnlineWait)
	defer deadline.Stop()
	tick := time.NewTicker(reviewRouteOnlinePoll)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return route
		case <-deadline.C:
			return route
		case <-tick.C:
			next, err := f.delivery.memberRoute(swarmID, mem, true)
			if err != nil {
				return route
			}
			route = next
			if route.canSendNow || route.protoVersion != ComlinkProtoV2 {
				return route
			}
		}
	}
}

func (f *RemoteOperations) prepareReviewForwardCodeSyncWithRelease(
	ctx context.Context,
	peerNum, swarmID, normMem string,
	task *swarm.TaskRecord,
	wsURIs []string,
	peerSupportsGitRef, peerSupportsROSync bool,
) (*CodeSyncSpec, string, []CodeSyncSpec, map[string]string, func(error), error) {
	if f == nil || task == nil {
		return nil, "", nil, nil, nil, nil
	}
	repos, repoErr := resolveTaskLocalGitReposFromURIs(ctx, wsURIs, task.OwnedPaths, task.ReadPaths)
	if repoErr != nil || len(repos) == 0 {
		return nil, "", nil, nil, nil, repoErr
	}
	gen := int(task.Generation)
	if gen <= 0 {
		gen = 1
	}

	var specs []CodeSyncSpec
	var shaMap map[string]string
	var releases []func(error)
	firstWritableIdx := -1
	abortReleases := func(err error) {
		if rel := combineReleaseFuncs(releases); rel != nil {
			rel(err)
		}
	}

	stampReviewRepoSpec := func(spec *CodeSyncSpec, repo resolvedGitRepo) {
		if spec.RepoFingerprint == "" {
			spec.RepoFingerprint = repo.fp
		}
		if repo.fromMultiRepoParent {
			spec.FromMultiRepoParent = true
			if spec.ChildRepoPrefix == "" {
				spec.ChildRepoPrefix = repo.childPrefix
			}
		}
	}

	for _, repo := range repos {
		repoOwned := task.OwnedPaths
		probeURIs := wsURIs
		if repo.fromMultiRepoParent {
			repoOwned = repo.scopedPaths
			probeURIs = append([]string{(&url.URL{Scheme: "file", Path: filepath.ToSlash(repo.dir)}).String()}, wsURIs...)
		}
		repoReadOnly := task.ReadOnly || (repo.fromMultiRepoParent && len(repoOwned) == 0)
		isWritableRepo := !repoReadOnly && len(repoOwned) > 0
		// Worker deliverable for this generation; if swap_stalled_witness rolled task generation
		// forward (g1 -> g2) without a new worker run, the newest prior landed out ref (g<gen-1>..g1).
		targetSHA := resolveReviewDeliverableSHA(ctx, repo.dir, swarmID, task.Name, gen)

		// Local-worker writable deliverable (no remote reverse code_sync ref): ephemerally snapshot
		// OwnedPaths without mutating HEAD/.git/index so remote witnesses can inspect disk edits.
		if targetSHA == "" && !repoReadOnly && len(repoOwned) > 0 && (len(repos) == 1 || repo.fromMultiRepoParent || repoHasOwnedPathCandidate(repo.dir, repoOwned)) {
			probeCtx, probeCancel := context.WithTimeout(ctx, defaultRepoSyncProbeTimeout)
			probeRes, explicitMiss, allowSeed, probeErr := f.probeRepoHeadsForForwardSync(probeCtx, peerNum, repo.fp, probeURIs)
			probeCancel()
			if probeErr != nil {
				abortReleases(probeErr)
				return nil, "", nil, nil, nil, fmt.Errorf("comlinkbridge: review_request repo_sync_probe failed for %s (%s): %w", repo.dir, repo.fp, probeErr)
			}
			prepReq := PrepareCodeSyncRequest{
				Mode:                     CodeSyncModeGitBundle,
				RepoDir:                  repo.dir,
				SwarmID:                  swarmID,
				TaskName:                 task.Name,
				Generation:               gen,
				Direction:                CodeSyncDirectionIn,
				BaseSHA:                  resolveTrueBaseSHA(ctx, repo.dir, ""),
				PeerTips:                 probeRes.Tips,
				ScopedPaths:              append([]string(nil), repoOwned...),
				AutoCheckpoint:           true,
				MaxBundleBytes:           f.maxTransferBytes,
				PeerSupportsGitRefRemote: peerSupportsGitRef && !allowSeed,
				DisableGitRefFallback:    allowSeed,
				AllowFullSeed:            allowSeed,
			}
			prepared, prepErr := PrepareCodeSync(ctx, prepReq)
			if prepErr != nil {
				if explicitMiss && !allowSeed && errors.Is(prepErr, ErrNoCommonGitBase) {
					prepErr = fmt.Errorf("%w (peer authorized cold bootstrap; set %s=1 on sender to export a full seed)", prepErr, EnvComlinkColdBootstrapSend)
				}
				abortReleases(prepErr)
				return nil, "", nil, nil, nil, fmt.Errorf("comlinkbridge: review_request PrepareCodeSync failed for %s (%s): %w", repo.dir, repo.fp, prepErr)
			}
			if prepared == nil || prepared.Spec.Mode == "" || prepared.Spec.Mode == CodeSyncModeNone {
				continue
			}
			specCopy := prepared.Spec
			stampReviewRepoSpec(&specCopy, repo)
			if len(prepared.BundleBytes) > 0 {
				xferID, totalSHA, sErr := f.delivery.SendTransfer(ctx, peerNum, swarmID, normMem, task.Name, ChunkKindGitBundle, prepared.BundleBytes)
				if sErr != nil {
					abortReleases(sErr)
					return nil, "", nil, nil, nil, fmt.Errorf("comlinkbridge: review_request SendTransfer(git_bundle) failed for %s (%s): %w", repo.dir, repo.fp, sErr)
				}
				specCopy.TransferID = xferID
				if totalSHA != "" {
					if shaMap == nil {
						shaMap = make(map[string]string, len(repos))
					}
					shaMap[xferID] = totalSHA
				}
			}
			if isWritableRepo && firstWritableIdx < 0 {
				firstWritableIdx = len(specs)
			}
			specs = append(specs, specCopy)
			continue
		}

		// Read-only tasks and clean tasks with no worker outRef still sync committed HEAD via
		// O(1) single-flight commit sync so remote verifiers never inspect stale checkouts.
		if targetSHA == "" {
			headSHA, hErr := resolveCommitSHA(ctx, repo.dir, "HEAD")
			if hErr != nil || headSHA == "" {
				continue
			}
			targetSHA = headSHA
		}

		specCopy, totalSHA, rel, sErr := f.delivery.syncCommittedRepoToPeerSingleFlight(
			ctx, peerNum, swarmID, normMem, task.Name, gen,
			repo.dir, repo.fp, targetSHA, probeURIs, peerSupportsGitRef, peerSupportsROSync,
		)
		if sErr != nil {
			abortReleases(sErr)
			return nil, "", nil, nil, nil, fmt.Errorf("comlinkbridge: review_request commit sync failed for %s (%s): %w", repo.dir, repo.fp, sErr)
		}
		if rel != nil {
			releases = append(releases, rel)
		}
		if specCopy.Mode == "" || specCopy.Mode == CodeSyncModeNone {
			continue
		}
		stampReviewRepoSpec(&specCopy, repo)
		if specCopy.TransferID != "" && totalSHA != "" {
			if shaMap == nil {
				shaMap = make(map[string]string, len(repos))
			}
			shaMap[specCopy.TransferID] = totalSHA
		}
		if isWritableRepo && firstWritableIdx < 0 {
			firstWritableIdx = len(specs)
		}
		specs = append(specs, specCopy)
	}
	if len(specs) == 0 {
		abortReleases(nil)
		return nil, "", nil, nil, nil, nil
	}
	if firstWritableIdx > 0 {
		specs[0], specs[firstWritableIdx] = specs[firstWritableIdx], specs[0]
	}
	primary := specs[0]
	var primarySHA string
	if primary.TransferID != "" && shaMap != nil {
		primarySHA = shaMap[primary.TransferID]
	}
	return &primary, primarySHA, specs, shaMap, combineReleaseFuncs(releases), nil
}

// DispatchRemoteReview delivers a reported task digest and full artifact bytes to a
// remote transport="comlink" verifier via SayFrame (zero 32,000 B truncation; automatically
// switches to 40 KiB SHA-256 chunked transfer whenever the marshaled JSON frame exceeds 56,000 B).
func (f *RemoteOperations) DispatchRemoteReview(ctx context.Context, swarmID string, mem *swarm.MemberRecord, task *swarm.TaskRecord, artifactDigest string, artifactBytes []byte) (retErr error) {
	if f == nil || mem == nil || task == nil {
		return nil
	}
	normMem := normalizeMember(mem.Name)
	route, err := f.delivery.memberRoute(swarmID, mem, true)
	if err != nil {
		return err
	}
	wsURIs, swarmPermPolicy := f.swarmMetadata(swarmID)
	costTier := mem.CostTier
	if costTier == "" {
		costTier = task.CostTier
	}
	permPolicy := mem.PermissionPolicy
	if permPolicy == "" {
		permPolicy = swarmPermPolicy
	}

	op := remoteOpMessage{
		NectereOp:          OpReviewRequest,
		ProtoVersion:       route.protoVersion,
		MsgID:              newMsgID(),
		SwarmID:            swarmID,
		MemberName:         normMem,
		TaskName:           task.Name,
		TaskID:             task.TaskID,
		Generation:         task.Generation,
		SpecRevision:       task.SpecRevision,
		Purpose:            task.Purpose,
		Assignee:           task.Assignee,
		AcceptanceCriteria: task.AcceptanceCriteria,
		ReportSummary:      task.ReportSummary,
		ArtifactDigest:     artifactDigest,
		ArtifactPreview:    string(artifactBytes),
		Brief:              mem.Brief,
		Agent:              mem.Agent,
		ModelRequested:     mem.ModelRequested,
		ModelEnum:          mem.ModelEnum,
		ModelLabel:         mem.ModelLabel,
		CostTier:           costTier,
		PermissionPolicy:   permPolicy,
		WorkspaceURIs:      wsURIs,
		OwnedPaths:         append([]string(nil), task.OwnedPaths...),
		ReadPaths:          append([]string(nil), task.ReadPaths...),
		SiblingScopes:      f.swarmSiblingScopes(swarmID, task.Name),
		ReadOnly:           task.ReadOnly,
	}
	return f.dispatchRemoteReviewOp(ctx, swarmID, normMem, route, mem, task, wsURIs, costTier, artifactDigest, artifactBytes, op)
}

func (f *RemoteOperations) dispatchRemoteReviewOp(
	ctx context.Context,
	swarmID, normMem string,
	route operationRoute,
	mem *swarm.MemberRecord,
	task *swarm.TaskRecord,
	wsURIs []string,
	costTier, artifactDigest string,
	artifactBytes []byte,
	op remoteOpMessage,
) (retErr error) {
	if _, elErr := prepareAndValidateOutboundEligibility(&op, route, mem, task, costTier, true); elErr != nil {
		return elErr
	}

	// A v2 verifier circuit that is not online yet would get this frame queued and later
	// flushed without any git_bundle transfer, i.e. a code-less review the witness cannot
	// materialize. When a deliverable commit exists, wait briefly for the circuit, then fail
	// the dispatch (the swarm layer retries and escalates) rather than queue CodeSync: nil.
	if !route.canSendNow && route.protoVersion == ComlinkProtoV2 {
		if deliverableSHA := reviewDeliverableTargetSHA(ctx, swarmID, task, wsURIs); deliverableSHA != "" {
			prevPeer, prevProto := route.peerNumber, route.protoVersion
			route = f.awaitReviewRouteOnline(ctx, swarmID, mem, route)
			if route.peerNumber != prevPeer || route.protoVersion != prevProto {
				op.ProtoVersion = route.protoVersion
				if _, elErr := prepareAndValidateOutboundEligibility(&op, route, mem, task, costTier, true); elErr != nil {
					return elErr
				}
			}
			if !route.canSendNow && route.protoVersion == ComlinkProtoV2 {
				return fmt.Errorf("comlinkbridge: review_request for deliverable %s cannot carry code_sync while the peer circuit is not online (swarm=%s member=%s task=%s gen=%d); refusing to queue review without code",
					shortSeedSHA(deliverableSHA), swarmID, normMem, task.Name, task.Generation)
			}
		}
	}
	peerNum, canSendNow, protoVer, peerSupportsGitRef, peerSupportsROSync := route.peerNumber, route.canSendNow, route.protoVersion, route.supportsGitRef, route.supportsROCommitSync

	var codeSyncSpec *CodeSyncSpec
	var codeSyncSHA string
	var codeSyncs []CodeSyncSpec
	var codeSyncSHAs map[string]string
	var releaseSync func(error)
	defer func() {
		if releaseSync != nil {
			releaseSync(retErr)
		}
	}()
	if canSendNow && protoVer == ComlinkProtoV2 {
		var csErr error
		codeSyncSpec, codeSyncSHA, codeSyncs, codeSyncSHAs, releaseSync, csErr = f.prepareReviewForwardCodeSyncWithRetry(ctx, peerNum, swarmID, normMem, task, wsURIs, peerSupportsGitRef, peerSupportsROSync)
		if csErr != nil {
			codeSyncSpec, codeSyncSHA, codeSyncs, codeSyncSHAs = nil, "", nil, nil
		}
		if codeSyncSpec == nil {
			// A witness that receives review_request without code_sync cannot materialize the
			// worker's commit. When a deliverable commit exists, fail the dispatch (the swarm
			// layer retries and escalates) instead of silently sending CodeSync: nil.
			if deliverableSHA := reviewDeliverableTargetSHA(ctx, swarmID, task, wsURIs); deliverableSHA != "" {
				if csErr == nil {
					csErr = errors.New("code_sync preparation produced no spec")
				}
				return fmt.Errorf("comlinkbridge: review_request code_sync failed for deliverable %s (swarm=%s member=%s task=%s gen=%d); refusing to dispatch review without code: %w",
					shortSeedSHA(deliverableSHA), swarmID, normMem, task.Name, task.Generation, csErr)
			}
			if csErr != nil {
				log.Printf("[comlinkbridge/federation] review_request code_sync skipped, no deliverable commit to sync (swarm=%s member=%s task=%s): %v", swarmID, normMem, task.Name, csErr)
			}
		}
	} else if protoVer != ComlinkProtoV2 {
		// Legacy v1 peers have no code_sync channel at all; make the degraded review loud.
		if deliverableSHA := reviewDeliverableTargetSHA(ctx, swarmID, task, wsURIs); deliverableSHA != "" {
			log.Printf("[comlinkbridge/federation] WARNING review_request to v1 peer cannot carry code_sync for deliverable %s (swarm=%s member=%s task=%s gen=%d)",
				shortSeedSHA(deliverableSHA), swarmID, normMem, task.Name, task.Generation)
		}
	}

	op.ProtoVersion = protoVer
	op.CodeSync = codeSyncSpec
	op.CodeSyncSHA256 = codeSyncSHA
	op.CodeSyncs = codeSyncs
	op.CodeSyncSHA256s = codeSyncSHAs
	payload, err := json.Marshal(op)
	if err != nil {
		return err
	}

	// Trigger packet_mesh (when supported) or 40 KiB chunking whenever the marshaled JSON frame exceeds 56,000 B.
	if ShouldChunkFrame(payload) {
		if err := f.attachOversizedArtifact(ctx, peerNum, swarmID, normMem, task.Name, task.Generation, PacketKindWork, artifactDigest, artifactBytes, &op); err != nil {
			return err
		}
		op.ArtifactPreview = ""
		payload, err = json.Marshal(op)
		if err != nil {
			return err
		}
	}

	return f.delivery.deliverOperation(ctx, route, op, payload)
}

// SendWorkReport transmits an OpWorkReport frame back to peer (auto-chunking
// Content via 40 KiB SendTransfer + ArtifactTransferID + ArtifactSHA256 whenever
// ShouldChunkFrame(payload) is true) and delivers via sendFrameOrQueue.
func (f *RemoteOperations) SendWorkReport(ctx context.Context, peer string, req WorkReportRequest) error {
	if f == nil {
		return errors.New("comlink federation bridge unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	route, capPtr, acceptsPtr, err := f.delivery.returnRoute(ctx, peer, req.Capacity == nil)
	if err != nil {
		return err
	}
	peerNum, protoVer := route.peerNumber, route.protoVersion
	if req.Capacity != nil {
		cp := cloneHostCapacity(*req.Capacity)
		capPtr = &cp
	}

	var tokenUsage map[string]uint64
	if len(req.TokenUsage) > 0 {
		tokenUsage = make(map[string]uint64, len(req.TokenUsage))
		for k, v := range req.TokenUsage {
			tokenUsage[k] = v
		}
	}

	normMem := normalizeMember(req.MemberName)
	var codeSyncSpec *CodeSyncSpec
	var codeSyncSHA string
	if req.CodeSync != nil {
		specCopy := req.CodeSync.Spec
		if len(req.CodeSync.BundleBytes) > 0 {
			if specCopy.Mode == "" {
				specCopy.Mode = CodeSyncModeGitBundle
			}
			xferID, totalSHA, sErr := f.delivery.SendTransfer(ctx, peerNum, req.SwarmID, normMem, req.TaskName, ChunkKindGitBundle, req.CodeSync.BundleBytes)
			if sErr != nil {
				return sErr
			}
			specCopy.TransferID = xferID
			codeSyncSHA = totalSHA
		}
		if specCopy.Mode != "" && specCopy.Mode != CodeSyncModeNone {
			codeSyncSpec = &specCopy
		}
	}

	op := remoteOpMessage{
		NectereOp:      OpWorkReport,
		ProtoVersion:   protoVer,
		MsgID:          newMsgID(),
		SwarmID:        req.SwarmID,
		MemberName:     normMem,
		TaskName:       req.TaskName,
		Generation:     req.Generation,
		Slot:           req.Slot,
		Content:        req.Content,
		Summary:        req.Summary,
		Outcome:        req.Outcome,
		Attestation:    req.Attestation,
		TokenUsage:     tokenUsage,
		UsageDetail:    cloneTokenUsage(req.UsageDetail),
		Capacity:       capPtr,
		AcceptsSelf:    acceptsPtr,
		CodeSync:       codeSyncSpec,
		CodeSyncSHA256: codeSyncSHA,
	}
	usedPortus := false
	if req.Content != "" {
		hasPacketMesh := false
		if capProv, ok := f.delivery.(packetMeshCapabilityProvider); ok && capProv.peerSupportsPacketMesh(peerNum) {
			if fetchProv, ok := f.delivery.(packetMeshFetcherProvider); ok && fetchProv.PacketMeshFetcher() != nil {
				hasPacketMesh = true
			}
		}
		if !hasPacketMesh {
			if portusProv, ok := f.delivery.(portusWorkReportProvider); ok {
				signed, shaHex, used, pErr := portusProv.preparePortusWorkReport(
					peerNum, req.SwarmID, normMem, req.TaskName, req.Generation,
					req.Slot, req.Summary, req.Outcome, req.Attestation,
					req.WorkReport, req.SignedWorkReport, []byte(req.Content),
				)
				if pErr != nil {
					return pErr
				}
				if used {
					op.Content = ""
					op.ArtifactPull = true
					op.SignedWorkReport = signed
					op.ArtifactSHA256 = shaHex
					usedPortus = true
				}
			}
		}
	}
	payload, err := json.Marshal(op)
	if err != nil {
		return err
	}

	if usedPortus {
		if ShouldChunkFrame(payload) {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
			return fmt.Errorf("%w: frame %s metadata size %d exceeds chunk trigger %d", ErrFrameTooLarge, op.NectereOp, len(payload), FrameChunkTriggerBytes)
		}
	} else if ShouldChunkFrame(payload) {
		if req.Content == "" {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
			return fmt.Errorf("%w: frame %s size %d exceeds chunk trigger %d with empty content", ErrFrameTooLarge, op.NectereOp, len(payload), FrameChunkTriggerBytes)
		}
		if err := f.attachOversizedArtifact(ctx, peerNum, req.SwarmID, normMem, req.TaskName, req.Generation, PacketKindWork, req.Summary, []byte(req.Content), &op); err != nil {
			return err
		}
		op.Content = ""
		payload, err = json.Marshal(op)
		if err != nil {
			return err
		}
		if ShouldChunkFrame(payload) {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
			return fmt.Errorf("%w: frame %s metadata size %d exceeds chunk trigger %d", ErrFrameTooLarge, op.NectereOp, len(payload), FrameChunkTriggerBytes)
		}
	}

	return f.delivery.deliverOperation(ctx, route, op, payload)
}

// SendWitnessReview transmits an OpWitnessReview frame back to peer via sendFrameOrQueue.
func (f *RemoteOperations) SendWitnessReview(ctx context.Context, peer string, req WitnessReviewRequest) error {
	if f == nil {
		return errors.New("comlink federation bridge unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	route, _, _, err := f.delivery.returnRoute(ctx, peer, false)
	if err != nil {
		return err
	}
	protoVer := route.protoVersion

	normMem := normalizeMember(req.MemberName)
	op := remoteOpMessage{
		NectereOp:    OpWitnessReview,
		ProtoVersion: protoVer,
		MsgID:        newMsgID(),
		SwarmID:      req.SwarmID,
		MemberName:   normMem,
		TaskName:     req.TaskName,
		Generation:   req.Generation,
		Dissent:      req.Dissent,
		Assessment:   req.Assessment,
		Attestation:  req.Attestation,
	}
	payload, err := json.Marshal(op)
	if err != nil {
		return err
	}
	if ShouldChunkFrame(payload) {
		if req.Assessment != "" {
			if err := f.attachOversizedArtifact(ctx, route.peerNumber, req.SwarmID, normMem, req.TaskName, 0, PacketKindReview, firstLineSummary(req.Assessment, 240), []byte(req.Assessment), &op); err == nil {
				op.Assessment = ""
				if p, mErr := json.Marshal(op); mErr == nil {
					payload = p
				}
			} else if !errors.Is(err, ErrFrameTooLarge) {
				return err
			}
		}
		if ShouldChunkFrame(payload) {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
			return fmt.Errorf("%w: frame %s size %d exceeds chunk trigger %d", ErrFrameTooLarge, op.NectereOp, len(payload), FrameChunkTriggerBytes)
		}
	}

	return f.delivery.deliverOperation(ctx, route, op, payload)
}

// DispatchChildSwarmRaw implements swarm.FederationRawHookDispatcher (v2 only) and
// records the outbound RemoteChildRecord before wire emission so inbound
// blackboard_promote and child_rollup_return ownership checks stay fail-closed.
func (f *RemoteOperations) DispatchChildSwarmRaw(ctx context.Context, peer, swarmID, parentTaskName, childSwarmID string, grantRaw, blackboardSeedRaw json.RawMessage) error {
	return f.DispatchChildSwarmWithSync(ctx, peer, swarmID, parentTaskName, childSwarmID, grantRaw, blackboardSeedRaw, nil)
}

// PruneChildSwarmRaw implements swarm.FederationRawHookDispatcher (v2 only).
func (f *RemoteOperations) PruneChildSwarmRaw(ctx context.Context, peer, swarmID, childSwarmID, reason string) error {
	return f.delivery.sendV2RawOp(ctx, peer, remoteOpMessage{
		NectereOp:    OpChildSwarmPrune,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        newMsgID(),
		SwarmID:      swarmID,
		ChildSwarmID: childSwarmID,
		Reason:       reason,
	}, true)
}

// ReturnChildRollupRaw implements swarm.FederationRawHookDispatcher (v2 only),
// streaming optional proofArchive via 40 KiB Kind="proof_archive" chunks.
func (f *RemoteOperations) ReturnChildRollupRaw(ctx context.Context, peer, swarmID, parentTaskName, childSwarmID string, rollupRaw json.RawMessage, proofArchive []byte) error {
	peerNum, protoVer, err := f.delivery.resolvePeerCircuit(ctx, peer)
	if err != nil {
		return err
	}
	if protoVer == ComlinkProtoV1 {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
		return ErrRemoteParentUnsupported
	}
	var xferID, xferSHA string
	if len(proofArchive) > 0 {
		xferID, xferSHA, err = f.delivery.SendTransfer(ctx, peerNum, swarmID, "", parentTaskName, ChunkKindProofArchive, proofArchive)
		if err != nil {
			return err
		}
	}
	return f.delivery.sendV2RawOp(ctx, peerNum, remoteOpMessage{
		NectereOp:              OpChildRollupReturn,
		ProtoVersion:           ComlinkProtoV2,
		MsgID:                  newMsgID(),
		SwarmID:                swarmID,
		ParentTaskName:         parentTaskName,
		ChildSwarmID:           childSwarmID,
		RollupRaw:              rollupRaw,
		ProofArchiveTransferID: xferID,
		ProofArchiveSHA256:     xferSHA,
	}, true)
}

// PromoteBlackboardRaw implements swarm.FederationRawHookDispatcher (v2 only;
// returns ErrRemoteParentUnsupported on v1 peers).
func (f *RemoteOperations) PromoteBlackboardRaw(ctx context.Context, peer, swarmID string, entryRaw json.RawMessage) error {
	return f.delivery.sendV2RawOp(ctx, peer, remoteOpMessage{
		NectereOp:          OpBlackboardPromote,
		ProtoVersion:       ComlinkProtoV2,
		MsgID:              newMsgID(),
		SwarmID:            swarmID,
		BlackboardEntryRaw: entryRaw,
	}, true)
}

// RequestAccordVoteRaw implements swarm.FederationRawHookDispatcher.
func (f *RemoteOperations) RequestAccordVoteRaw(ctx context.Context, peer, swarmID, memberName, gateID string, payload json.RawMessage) error {
	return f.delivery.sendV2RawOp(ctx, peer, remoteOpMessage{
		NectereOp:    OpAccordVoteRequest,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        newMsgID(),
		SwarmID:      swarmID,
		MemberName:   normalizeMember(memberName),
		GateID:       gateID,
		Payload:      payload,
	}, false)
}

// DispatchChildSwarmWithSync streams optional git_bundle code-sync chunks and sends
// child_swarm_dispatch (v2 only) to peer.
func (f *RemoteOperations) DispatchChildSwarmWithSync(ctx context.Context, peer, swarmID, parentTaskName, childSwarmID string, grantRaw, blackboardSeedRaw json.RawMessage, codeSync *PreparedCodeSync) error {
	peerNum, protoVer, err := f.delivery.resolvePeerCircuit(ctx, peer)
	if err != nil {
		return err
	}
	if protoVer == ComlinkProtoV1 {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
		return ErrRemoteParentUnsupported
	}
	var specPtr *CodeSyncSpec
	if codeSync != nil {
		specCopy := codeSync.Spec
		if len(codeSync.BundleBytes) > 0 {
			xferID, _, sErr := f.delivery.SendTransfer(ctx, peerNum, swarmID, "", parentTaskName, ChunkKindGitBundle, codeSync.BundleBytes)
			if sErr != nil {
				return sErr
			}
			specCopy.TransferID = xferID
		}
		specPtr = &specCopy
	}
	created, err := f.recordOutboundChildForDispatch(peerNum, swarmID, parentTaskName, childSwarmID, grantRaw, specPtr)
	if err != nil {
		return err
	}
	f.delivery.reserveRemoteSlot(peerNum, swarmID+":child:"+childSwarmID, time.Now().UTC())
	if err := f.delivery.sendV2RawOp(ctx, peerNum, remoteOpMessage{
		NectereOp:          OpChildSwarmDispatch,
		ProtoVersion:       ComlinkProtoV2,
		MsgID:              newMsgID(),
		SwarmID:            swarmID,
		ParentTaskName:     parentTaskName,
		ChildSwarmID:       childSwarmID,
		DelegationGrantRaw: grantRaw,
		BlackboardSeedRaw:  blackboardSeedRaw,
		CodeSync:           specPtr,
	}, true); err != nil {
		if created && isNonQueuedDispatchError(err) {
			f.deleteRemoteChild(childSwarmID)
		}
		return err
	}
	return nil
}

// ReturnChildRollupWithSync streams referenced output artifacts, optional reverse git_bundle
// code sync, and gzipped RemoteChildProofArchive (Kind="proof_archive"), then sends
// child_rollup_return carrying the signed ChildSwarmProofRollup.
func (f *RemoteOperations) ReturnChildRollupWithSync(ctx context.Context, peer, swarmID, parentTaskName, childSwarmID string, rollupRaw json.RawMessage, proofArchive []byte, codeSync *PreparedCodeSync, extraArtifacts ...OutboundArtifactTransfer) error {
	peerNum, protoVer, err := f.delivery.resolvePeerCircuit(ctx, peer)
	if err != nil {
		return err
	}
	if protoVer == ComlinkProtoV1 {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
		return ErrRemoteParentUnsupported
	}
	for _, art := range extraArtifacts {
		if len(art.Payload) == 0 {
			continue
		}
		kind := art.Kind
		if kind == "" {
			kind = ChunkKindArtifact
		}
		if _, _, sErr := f.delivery.SendTransfer(ctx, peerNum, swarmID, "", parentTaskName, kind, art.Payload); sErr != nil {
			return sErr
		}
	}
	var specPtr *CodeSyncSpec
	if codeSync != nil {
		specCopy := codeSync.Spec
		if len(codeSync.BundleBytes) > 0 {
			xferID, _, sErr := f.delivery.SendTransfer(ctx, peerNum, swarmID, "", parentTaskName, ChunkKindGitBundle, codeSync.BundleBytes)
			if sErr != nil {
				return sErr
			}
			specCopy.TransferID = xferID
		}
		specPtr = &specCopy
	}
	var xferID, xferSHA string
	if len(proofArchive) > 0 {
		xferID, xferSHA, err = f.delivery.SendTransfer(ctx, peerNum, swarmID, "", parentTaskName, ChunkKindProofArchive, proofArchive)
		if err != nil {
			return err
		}
	}
	return f.delivery.sendV2RawOp(ctx, peerNum, remoteOpMessage{
		NectereOp:              OpChildRollupReturn,
		ProtoVersion:           ComlinkProtoV2,
		MsgID:                  newMsgID(),
		SwarmID:                swarmID,
		ParentTaskName:         parentTaskName,
		ChildSwarmID:           childSwarmID,
		RollupRaw:              rollupRaw,
		ProofArchiveTransferID: xferID,
		ProofArchiveSHA256:     xferSHA,
		CodeSync:               specPtr,
	}, true)
}
