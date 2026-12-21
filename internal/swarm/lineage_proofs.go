package swarm

import (
	"bytes"
	"compress/gzip"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lineage"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

// --- Signed Merkle-Shallow ChildSwarmProofRollup & RemoteChildProofArchive ---

func rollupPreimage(r ChildSwarmProofRollup) ChildSwarmProofRollup { return lineage.RollupPreimage(r) }

func sortUniqueStrings(in []string) []string { return lineage.SortUniqueStrings(in) }

func computeDescendantWorkersDigest(sortedPubIDs []string) string {
	return lineage.ComputeDescendantWorkersDigest(sortedPubIDs)
}

func populateChildRollupDescendantWorkers(rollup *ChildSwarmProofRollup, sortedPubs []string, stores ...*ArtifactStore) error {
	return lineage.PopulateChildRollupDescendantWorkers(rollup, sortedPubs, stores...)
}

func decodeDescendantWorkersArtifact(rollup *ChildSwarmProofRollup, stores ...*ArtifactStore) ([]string, error) {
	return lineage.DecodeDescendantWorkersArtifact(rollup, stores...)
}

func verifyChildSwarmProofRollup(rollup *ChildSwarmProofRollup, childCoordPub nex.Public) error {
	return lineage.VerifyChildSwarmProofRollup(rollup, childCoordPub)
}

func verifyChildSwarmProofRollupWithArtifacts(rollup *ChildSwarmProofRollup, childCoordPub nex.Public, stores ...*ArtifactStore) ([]string, error) {
	return lineage.VerifyChildSwarmProofRollupWithArtifacts(rollup, childCoordPub, stores...)
}

// buildChildSwarmProofRollup constructs and Ed25519-signs a Merkle-shallow
// ChildSwarmProofRollup for a terminal child swarm (O(direct children)).
func (m *Manager) buildChildSwarmProofRollup(
	parentSwarmID, parentTaskName, parentTaskID string,
	parentGen uint64,
	childSwarmID string,
) (retRollup *ChildSwarmProofRollup, retRaw []byte, retErr error) {
	start := time.Now()
	defer func() {
		emitLineageCryptoOutcome("rollup_seal", time.Since(start), retErr == nil)
	}()
	childLS, err := m.getLiveShallow(childSwarmID)
	if err != nil {
		return nil, nil, err
	}
	if err := m.ensureVaultAndArtifacts(childLS); err != nil {
		return nil, nil, err
	}

	if err := m.rlockHydrated(childLS); err != nil {
		return nil, nil, err
	}
	snap := childLS.snapshotLocked()
	vault := childLS.vault
	childArts := childLS.artifacts
	childLS.mu.RUnlock()

	if err := lineage.ValidateRollupParentBinding(snap, childSwarmID, parentSwarmID, parentTaskName, parentTaskID, parentGen); err != nil {
		return nil, nil, err
	}

	var directLeaves []RollupHandoffRef
	var directChildren []ChildRollupRef
	var accords []RollupAccordRef
	var workerPubs []string
	var workerConvs []string

	// Include child @coordinator (which was the parent worker W) and all non-verifier members.
	for _, mem := range snap.Members {
		if mem == nil {
			continue
		}
		if mem.Role == RoleCoordinator || IsWorkerLikeRole(mem.Role) {
			if mem.PublicID != "" {
				workerPubs = append(workerPubs, mem.PublicID)
			}
			if mem.ConversationID != "" {
				workerConvs = append(workerConvs, mem.ConversationID)
			}
		}
	}

	for _, tn := range snap.TaskOrder {
		t := snap.Tasks[tn]
		if t == nil {
			continue
		}
		if t.Result != nil {
			workerPubID := ""
			if am := snap.Members[t.Assignee]; am != nil {
				workerPubID = am.PublicID
				if workerPubID != "" {
					workerPubs = append(workerPubs, workerPubID)
				}
				if am.ConversationID != "" {
					workerConvs = append(workerConvs, am.ConversationID)
				}
			}
			var witPubs []string
			for _, wn := range t.RequiredWitnesses {
				if wm := snap.Members[wn]; wm != nil && wm.PublicID != "" {
					witPubs = append(witPubs, wm.PublicID)
				}
			}
			directLeaves = append(directLeaves, RollupHandoffRef{
				TaskName:      t.Name,
				TaskID:        t.TaskID,
				ProtocolID:    t.ProtocolID,
				Generation:    t.Generation,
				Head:          t.Result.Head,
				Outcome:       t.Result.Outcome,
				ResultHash:    nex.Hash(*t.Result),
				WorkerPubID:   workerPubID,
				WitnessPubIDs: witPubs,
			})
		}

		// Collect O(direct children) Merkle-shallow refs from each task's ChildSwarmIDs.
		for _, subID := range t.ChildSwarmIDs {
			var subRollup *ChildSwarmProofRollup
			var subRollupSHA string
			var subRemoteArchiveSHA string
			if ref, ok := t.Artifacts["child_rollup:"+subID]; ok && ref.Digest != "" {
				subRollupSHA = ref.Digest
				if raw, rErr := childArts.GetByDigest(ref.Digest); rErr == nil {
					var parsed ChildSwarmProofRollup
					if json.Unmarshal(raw, &parsed) == nil &&
						parsed.ChildSwarmID == subID &&
						parsed.ParentSwarmID == childSwarmID &&
						parsed.ParentTaskID == t.TaskID {
						subRollup = &parsed
					}
				}
			}
			if ref, ok := t.Artifacts["remote_proof_archive:"+subID]; ok && ref.Digest != "" {
				subRemoteArchiveSHA = ref.Digest
			}
			if subRollup == nil {
				// Fallback: build rollup directly if sub-child is local and terminal.
				if built, raw, bErr := m.buildChildSwarmProofRollup(childSwarmID, t.Name, t.TaskID, t.Generation, subID); bErr == nil {
					subRollup = built
					if putRef, pErr := childArts.Put(raw, "application/json"); pErr == nil {
						subRollupSHA = putRef.Digest
					} else {
						sum := sha256.Sum256(raw)
						subRollupSHA = hex.EncodeToString(sum[:])
					}
				}
			}
			if subRollup != nil {
				directChildren = append(directChildren, ChildRollupRef{
					ChildSwarmID:            subRollup.ChildSwarmID,
					ChildGoalID:             subRollup.ChildGoalID,
					ChildPlanHead:           subRollup.ChildPlanHead,
					ChildStatus:             subRollup.ChildStatus,
					RollupArtifactSHA256:    subRollupSHA,
					RemoteProofBundleSHA256: subRemoteArchiveSHA,
					LeafCount:               len(subRollup.DirectLeafHandoffs),
					ResourceTotals:          subRollup.ResourceTotals,
				})
				workerPubs = append(workerPubs, subRollup.DescendantWorkerPubIDs...)
				workerConvs = append(workerConvs, subRollup.DescendantWorkerConvIDs...)
			}
		}
	}

	for _, gid := range snap.AccordOrder {
		ac := snap.Accords[gid]
		if ac == nil || ac.Phase == nex.AccordPhaseOpen || (IsV3AccordPrivacy(ac.Privacy) && ac.Phase == nex.AccordPhaseExpired) {
			continue
		}
		winner := ""
		if ac.Outcome != nil {
			winner = ac.Outcome.WinningOptionID
		}
		accords = append(accords, RollupAccordRef{
			GateID:          ac.GateID,
			AccordID:        ac.AccordID,
			Head:            ac.Head,
			Phase:           ac.Phase,
			WinningOptionID: winner,
			Sealed:          ac.Privacy == nex.BallotPrivacyTwoPhaseSealed || ac.Privacy == nex.BallotPrivacyThresholdPaillier,
		})
	}

	sortedPubs := sortUniqueStrings(workerPubs)
	sortedConvs := sortUniqueStrings(workerConvs)
	if len(sortedPubs) > maxDescendantWorkersV2Count {
		return nil, nil, fmt.Errorf("descendant workers (%d) exceeds v2 ceiling %d", len(sortedPubs), maxDescendantWorkersV2Count)
	}
	// Sum deduplicated tokens across descendant worker conversations via UsageTracker + remote tracker + remote rollups.
	var localTokens, remoteTokens uint64
	if m.usageTracker != nil && len(sortedConvs) > 0 {
		localTokens = m.usageTracker.TotalTokensForConvs(sortedConvs)
	}
	if childLS.treeTracker != nil && len(sortedConvs) > 0 {
		remoteTokens = childLS.treeTracker.RemoteTokensForConvs(sortedConvs)
	}
	tokenTotal := lineage.ProjectRollupTokenTotal(localTokens, remoteTokens, directChildren)

	// Parent binding fields are ALWAYS taken exclusively from snap.Lineage (never from caller args).
	rollup := &ChildSwarmProofRollup{
		Version:                 1,
		ParentSwarmID:           snap.Lineage.ParentSwarmID,
		ParentTaskName:          snap.Lineage.ParentTaskName,
		ParentTaskID:            snap.Lineage.ParentTaskID,
		ParentGeneration:        snap.Lineage.ParentGeneration,
		DelegationGrantHash:     snap.Lineage.DelegationGrantHash,
		ChildSwarmID:            snap.SwarmID,
		ChildGoalID:             snap.NexumGoalID,
		ChildPlanHead:           snap.NexumPlanHead,
		ChildStatus:             snap.Status,
		DirectLeafHandoffs:      directLeaves,
		DirectChildRollups:      directChildren,
		AccordBundles:           accords,
		DescendantWorkerConvIDs: sortedConvs,
		ResourceTotals: model.ResourceUse{
			Resource: "tokens",
			Used:     tokenTotal,
		},
		SealedAtUTC: m.nowForLineage().UTC().Format(time.RFC3339Nano),
	}
	if err := populateChildRollupDescendantWorkers(rollup, sortedPubs, childArts); err != nil {
		return nil, nil, err
	}

	sig, err := vault.SignDomain(RoleCoordinator, ChildRollupDomain, rollupPreimage(*rollup))
	if err != nil {
		return nil, nil, fmt.Errorf("sign ChildSwarmProofRollup for %s: %w", childSwarmID, err)
	}
	rollup.SignatureHex = hex.EncodeToString(sig)

	raw, err := json.Marshal(rollup)
	if err != nil {
		return nil, nil, err
	}
	return rollup, raw, nil
}

// ExportRemoteChildProofArchive exports a terminal child swarm's complete self-contained
// proof archive (DelegationGrant, GrantChain, signed Rollup, GoalPlan, exported TaskHandoffs,
// AccordBundles, descendant worker IDs, and nested archives) as gzipped JSON + SHA-256 hex
// so a parent host's VerifySwarmTree can verify remote Comlink subtrees 100% offline.
func (m *Manager) ExportRemoteChildProofArchive(childSwarmID string) ([]byte, string, error) {
	_, gzBytes, shaHex, err := m.ExportRemoteChildProofBundle(childSwarmID)
	return gzBytes, shaHex, err
}

// ExportRemoteChildProofBundle returns both the signed ChildSwarmProofRollup JSON
// and the matching gzipped RemoteChildProofArchive + SHA-256 hex in one atomic pass
// so rollupJSON and archive.Rollup are byte-for-byte identical (used by t7b).
func (m *Manager) ExportRemoteChildProofBundle(childSwarmID string) (rollupJSON []byte, archiveGzip []byte, archiveSHA256 string, err error) {
	childLS, err := m.getLiveShallow(childSwarmID)
	if err != nil {
		return nil, nil, "", err
	}
	if err := m.ensureVaultAndArtifacts(childLS); err != nil {
		return nil, nil, "", err
	}

	if err := m.rlockHydrated(childLS); err != nil {
		return nil, nil, "", err
	}
	snap := childLS.snapshotLocked()
	vault := childLS.vault
	childArts := childLS.artifacts
	childLS.mu.RUnlock()

	if snap.Status == SwarmStatusActive {
		return nil, nil, "", fmt.Errorf("cannot export proof archive for active child swarm %s", childSwarmID)
	}

	rollup, rollupRaw, err := m.buildChildSwarmProofRollup("", "", "", 0, childSwarmID)
	if err != nil {
		return nil, nil, "", err
	}

	stores, _, releaseStores, err := childLS.residency.Acquire()
	if err != nil {
		return nil, nil, "", fmt.Errorf("acquire stores for ExportRemoteChildProofArchive(%s): %w", childSwarmID, err)
	}
	defer releaseStores()

	plan, err := stores.Goals.View(snap.NexumGoalID)
	if err != nil {
		return nil, nil, "", fmt.Errorf("export child GoalPlan %s: %w", snap.NexumGoalID, err)
	}

	var handoffs []nex.TaskHandoffV3
	for _, tn := range snap.TaskOrder {
		t := snap.Tasks[tn]
		if t == nil || t.Result == nil {
			continue
		}
		claimV3, ok := vault.ClaimV3(taskResultProtocolID(t))
		if !ok {
			return nil, nil, "", fmt.Errorf("missing V3 claim proof for child task %q", tn)
		}
		ho, err := stores.Coordination.ExportHandoffV3(claimV3, t.Result.Head, nex.TrustedSoDContextV3{RequireCausalSoD: claimV3.RequireCausalSoD})
		if err != nil {
			return nil, nil, "", fmt.Errorf("export child TaskHandoffV3 %q: %w", tn, err)
		}
		handoffs = append(handoffs, ho)
	}

	var accordBundles []nex.V3AccordExportBundle
	for _, gid := range snap.AccordOrder {
		ac := snap.Accords[gid]
		if ac == nil || ac.Phase == nex.AccordPhaseOpen || (IsV3AccordPrivacy(ac.Privacy) && ac.Phase == nex.AccordPhaseExpired) {
			continue
		}
		b, err := stores.Accords.ExportBundle(ac.AccordID)
		if err != nil {
			return nil, nil, "", fmt.Errorf("export child V3AccordExportBundle %q: %w", gid, err)
		}
		accordBundles = append(accordBundles, b)
	}

	var nested map[string]RemoteChildProofArchive
	for _, subRef := range rollup.DirectChildRollups {
		if subRef.RemoteProofBundleSHA256 != "" {
			if gzBytes, gErr := childArts.GetByDigest(subRef.RemoteProofBundleSHA256); gErr == nil {
				if subArch, dErr := decodeRemoteChildProofArchive(gzBytes); dErr == nil {
					if nested == nil {
						nested = make(map[string]RemoteChildProofArchive)
					}
					nested[subRef.ChildSwarmID] = *subArch
				}
			}
		} else if _, localErr := m.getLiveShallow(subRef.ChildSwarmID); localErr == nil {
			if subGz, _, eErr := m.ExportRemoteChildProofArchive(subRef.ChildSwarmID); eErr == nil {
				if subArch, dErr := decodeRemoteChildProofArchive(subGz); dErr == nil {
					if nested == nil {
						nested = make(map[string]RemoteChildProofArchive)
					}
					nested[subRef.ChildSwarmID] = *subArch
				}
			}
		}
	}

	var grant *DelegationGrant
	var grantChain []DelegationGrant
	if snap.Lineage != nil {
		grant = cloneDelegationGrant(snap.Lineage.DelegationGrant)
		grantChain = slices.Clone(snap.Lineage.GrantChain)
	}

	archive := RemoteChildProofArchive{
		Version:                 1,
		ChildSwarmID:            childSwarmID,
		DelegationGrant:         grant,
		GrantChain:              grantChain,
		Rollup:                  rollup,
		GoalPlan:                &plan,
		TaskHandoffs:            handoffs,
		AccordBundles:           accordBundles,
		DescendantWorkerPubIDs:  slices.Clone(rollup.DescendantWorkerPubIDs),
		DescendantWorkerConvIDs: slices.Clone(rollup.DescendantWorkerConvIDs),
		NestedArchives:          nested,
	}
	rawJSON, err := json.Marshal(archive)
	if err != nil {
		return nil, nil, "", err
	}
	var gzBuf bytes.Buffer
	gzw := gzip.NewWriter(&gzBuf)
	if _, err := gzw.Write(rawJSON); err != nil {
		_ = gzw.Close()
		return nil, nil, "", err
	}
	if err := gzw.Close(); err != nil {
		return nil, nil, "", err
	}
	gzBytes := gzBuf.Bytes()
	sum := sha256.Sum256(gzBytes)
	return rollupRaw, gzBytes, hex.EncodeToString(sum[:]), nil
}

func decodeRemoteChildProofArchive(gzBytes []byte) (*RemoteChildProofArchive, error) {
	return lineage.DecodeRemoteChildProofArchive(gzBytes)
}

// AttachRemoteChildRollup stores a remote Comlink child's signed ChildSwarmProofRollup
// and gzipped RemoteChildProofArchive inside parentSwarmID's ArtifactStore and links
// childSwarmID onto parentTaskName so parent ReportWork and offline VerifySwarmTree
// verify the remote subtree without network access (used by t7b_comlink_daemon_wiring).
func (m *Manager) AttachRemoteChildRollup(parentSwarmID, parentTaskName, childSwarmID string, rollupJSON, archiveGzip []byte) (rollupRef nex.ArtifactRef, archiveRef nex.ArtifactRef, err error) {
	parentLS, err := m.getLiveShallow(parentSwarmID)
	if err != nil {
		return nex.ArtifactRef{}, nex.ArtifactRef{}, err
	}
	if err := m.ensureVaultAndArtifacts(parentLS); err != nil {
		return nex.ArtifactRef{}, nex.ArtifactRef{}, err
	}
	arts, err := m.ensureArtifacts(parentLS)
	if err != nil {
		return nex.ArtifactRef{}, nex.ArtifactRef{}, err
	}
	var parsed ChildSwarmProofRollup
	if err := json.Unmarshal(rollupJSON, &parsed); err != nil {
		return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("invalid remote rollup JSON: %w", err)
	}
	if parsed.ChildSwarmID != childSwarmID {
		return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("remote rollup child_swarm_id %q != %q", parsed.ChildSwarmID, childSwarmID)
	}
	if parsed.ParentSwarmID != parentSwarmID {
		return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("remote rollup parent_swarm_id %q != %q", parsed.ParentSwarmID, parentSwarmID)
	}
	if strings.TrimSpace(parsed.ParentTaskID) == "" {
		return nex.ArtifactRef{}, nex.ArtifactRef{}, errors.New("remote rollup missing parent_task_id")
	}
	if len(archiveGzip) > 0 {
		arch, err := decodeRemoteChildProofArchive(archiveGzip)
		if err != nil {
			return nex.ArtifactRef{}, nex.ArtifactRef{}, err
		}
		if arch.ChildSwarmID != childSwarmID || arch.Rollup == nil {
			return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("remote proof archive child mismatch for %q", childSwarmID)
		}
		if nex.Hash(*arch.Rollup) != nex.Hash(parsed) {
			return nex.ArtifactRef{}, nex.ArtifactRef{}, errors.New("remote proof archive rollup does not match attached rollupJSON")
		}
	}

	cleanTask := sanitizeName(parentTaskName)
	// Pre-validate parent task existence, ParentTaskID binding, and assignee signature BEFORE storing artifacts.
	parentLS.mu.RLock()
	preT := parentLS.aggregate.Task(cleanTask)
	if preT == nil {
		preT = parentLS.aggregate.Task(strings.TrimSpace(parentTaskName))
	}
	if preT == nil {
		parentLS.mu.RUnlock()
		return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("parent task %q not found in %s", parentTaskName, parentSwarmID)
	}
	expectedTaskID := preT.TaskID
	expectedVersion := lifecycle.VersionOf(preT)
	assigneeName := preT.Assignee
	var assigneePub nex.Public
	var hasAssigneePub bool
	if assigneeName != "" && parentLS.vault != nil {
		if pub, ok, pErr := parentLS.vault.PublicKey(assigneeName); pErr == nil && ok {
			assigneePub = pub
			hasAssigneePub = true
		}
	}
	parentLS.mu.RUnlock()

	if parsed.ParentTaskID != expectedTaskID {
		return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("remote rollup parent_task_id %q != parent task %q (%s)", parsed.ParentTaskID, parentTaskName, expectedTaskID)
	}
	if hasAssigneePub {
		if _, err := verifyChildSwarmProofRollupWithArtifacts(&parsed, assigneePub, arts); err != nil {
			return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("remote rollup signature verification failed for %s: %w", childSwarmID, err)
		}
	}

	rollupRef, err = arts.Put(rollupJSON, "application/json")
	if err != nil {
		return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("store remote rollup artifact: %w", err)
	}
	if len(archiveGzip) > 0 {
		archiveRef, err = arts.Put(archiveGzip, "application/gzip")
		if err != nil {
			return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("store remote proof archive artifact: %w", err)
		}
	}

	parentLS.mu.Lock()
	t := parentLS.aggregate.Task(cleanTask)
	if t == nil {
		t = parentLS.aggregate.Task(strings.TrimSpace(parentTaskName))
	}
	if t == nil {
		parentLS.mu.Unlock()
		return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("parent task %q not found in %s", parentTaskName, parentSwarmID)
	}
	if parsed.ParentTaskID != t.TaskID {
		parentLS.mu.Unlock()
		return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("remote rollup parent_task_id %q != parent task %q (%s)", parsed.ParentTaskID, parentTaskName, t.TaskID)
	}
	attached, attachErr := parentLS.aggregate.AttachChildTaskRollup(t.Name, 0, lifecycle.ChildTaskRollup{Expected: expectedVersion, Rollup: parsed, RollupRef: rollupRef, ArchiveRef: archiveRef})
	if attachErr != nil {
		parentLS.mu.Unlock()
		return nex.ArtifactRef{}, nex.ArtifactRef{}, attachErr
	}
	t = attached

	parentLS.dirtySet.MarkTask(t.Name)
	_ = parentLS.flushDirtyLocked()
	parentLS.mu.Unlock()
	return rollupRef, archiveRef, nil
}

// --- Recursive Offline VerifySwarmTree ---

type treeVerifyContext struct {
	rootAuthorityPub *nex.Public
	ancestorWitPubs  map[string]bool
	ancestorWitConvs map[string]bool
	visited          map[string]bool
	includeRawJSON   bool
}

func (c *treeVerifyContext) cloneWithWitnesses(extraPubs, extraConvs []string) *treeVerifyContext {
	pubMap := make(map[string]bool, len(c.ancestorWitPubs)+len(extraPubs))
	for k, v := range c.ancestorWitPubs {
		pubMap[k] = v
	}
	for _, p := range extraPubs {
		if p != "" {
			pubMap[p] = true
		}
	}
	convMap := make(map[string]bool, len(c.ancestorWitConvs)+len(extraConvs))
	for k, v := range c.ancestorWitConvs {
		convMap[k] = v
	}
	for _, cv := range extraConvs {
		if cv != "" {
			convMap[cv] = true
		}
	}
	return &treeVerifyContext{
		rootAuthorityPub: c.rootAuthorityPub,
		ancestorWitPubs:  pubMap,
		ancestorWitConvs: convMap,
		visited:          c.visited,
		includeRawJSON:   c.includeRawJSON,
	}
}

// VerifySwarmTree recursively verifies a root swarm and all local & remote child
// swarms offline: VerifyGoalPlan, DelegationGrant + GrantChain, ConstraintsHash
// binding, single-planner match against parentHandoff.Claim.WorkerID, TaskHandoffs,
// AccordBundles, 100% GoalPlan.Revisions coverage (unless pruned+incomplete),
// signed ChildSwarmProofRollup pinned in MetadataHash & Manifest.Outputs, recomputed
// DescendantWorkersDigest, and PublicID+ConversationID cross-tree witness disjointness.
func (m *Manager) VerifySwarmTree(rootSwarmID string, includeRawJSON bool) (retReport *SwarmProofReport, retErr error) {
	start := time.Now()
	defer func() {
		// Emit tree-level event only; ObserveVerifySwarmProofs is already recorded per node
		// inside Manager.VerifySwarmProofs (avoid double-counting).
		emitLineageCryptoOutcome("verify_swarm_tree", time.Since(start), retErr == nil && retReport != nil && retReport.AllVerified)
	}()
	rootLS, err := m.getLiveShallow(rootSwarmID)
	if err != nil {
		return nil, err
	}
	if err := m.ensureVaultAndArtifacts(rootLS); err != nil {
		return nil, err
	}
	pub, ok, pErr := rootLS.vault.PublicKey(RoleCoordinator)
	if pErr != nil {
		return nil, fmt.Errorf("load root swarm %s coordinator public key: %w", rootSwarmID, pErr)
	}
	if !ok {
		return nil, fmt.Errorf("root swarm %s coordinator public key missing in KeyVault", rootSwarmID)
	}
	rootPub := &pub
	ctx := &treeVerifyContext{
		rootAuthorityPub: rootPub,
		ancestorWitPubs:  make(map[string]bool),
		ancestorWitConvs: make(map[string]bool),
		visited:          make(map[string]bool),
		includeRawJSON:   includeRawJSON,
	}
	return m.verifyLocalSwarmTreeNode(rootSwarmID, nil, nil, ctx)
}

func extractManifestFromHandoffV3(ho nex.TaskHandoffV3) (*nex.EvidenceManifest, []nex.TaskArtifact) {
	return ho.Terminal.Manifest, ho.Terminal.Artifacts
}

func (m *Manager) verifyLocalSwarmTreeNode(
	swarmID string,
	parentHandoff *nex.TaskHandoffV3,
	expectedRollup *ChildSwarmProofRollup,
	vctx *treeVerifyContext,
) (*SwarmProofReport, error) {
	if vctx.visited[swarmID] {
		return nil, fmt.Errorf("cycle detected in swarm tree at %q", swarmID)
	}
	vctx.visited[swarmID] = true

	report, err := m.VerifySwarmProofs(swarmID, vctx.includeRawJSON)
	if err != nil {
		return nil, err
	}
	report.DelegationVerified = true
	report.CrossTreeIndependent = true

	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	if err := m.ensureVaultAndArtifacts(ls); err != nil {
		return nil, err
	}
	if err := m.rlockHydrated(ls); err != nil {
		return nil, err
	}
	snap := ls.snapshotLocked()
	vault := ls.vault
	arts := ls.artifacts
	ls.mu.RUnlock()

	stores, _, releaseStores, err := ls.residency.Acquire()
	if err != nil {
		return nil, fmt.Errorf("acquire stores for VerifySwarmTree(%s): %w", swarmID, err)
	}
	defer releaseStores()

	plan, planErr := stores.Goals.View(snap.NexumGoalID)
	if planErr != nil {
		report.GoalPlanVerified = false
		report.AllVerified = false
	}

	// If this is a child swarm (parentHandoff != nil), verify DelegationGrant, GrantChain,
	// ConstraintsHash binding, sole-planner == DelegatePubID == parentHandoff.Claim.WorkerID,
	// ParentAuthority == parentHandoff.Task.Authority.ID(), rollup signature, and 100% GoalPlan coverage!
	if parentHandoff != nil {
		if snap.Lineage == nil || snap.Lineage.DelegationGrant == nil {
			report.DelegationVerified = false
			report.AllVerified = false
			report.Items = append(report.Items, ProofVerificationItem{
				Kind: "delegation_grant", Name: swarmID, Verified: false, Error: "missing DelegationGrant on child swarm",
			})
		} else {
			grant := snap.Lineage.DelegationGrant
			grantHash := DelegationGrantHash(*grant)
			var planPtr *nex.GoalPlan
			if planErr == nil {
				planPtr = &plan
			}
			delErr := lineage.VerifyDelegationBinding(
				grant,
				snap.Lineage.GrantChain,
				vctx.rootAuthorityPub,
				parentHandoff.Task.Authority.ID(),
				parentHandoff.Claim.WorkerID,
				planPtr,
			)
			if delErr != nil {
				report.DelegationVerified = false
				report.AllVerified = false
				report.Items = append(report.Items, ProofVerificationItem{
					Kind: "delegation_grant", Name: swarmID, ID: grantHash, Verified: false, Error: delErr.Error(),
				})
			} else {
				report.Items = append(report.Items, ProofVerificationItem{
					Kind: "delegation_grant", Name: swarmID, ID: grantHash, Verified: true,
				})
			}
		}

		var verifiedRollupPubs []string
		if expectedRollup != nil && planErr == nil && len(plan.Spec.Planners) == 1 {
			pubs, rErr := verifyChildSwarmProofRollupWithArtifacts(expectedRollup, plan.Spec.Planners[0], arts)
			if rErr != nil {
				report.AllVerified = false
				report.Items = append(report.Items, ProofVerificationItem{
					Kind: "child_rollup", Name: swarmID, Verified: false, Error: rErr.Error(),
				})
			} else if expectedRollup.ChildStatus != snap.Status {
				report.AllVerified = false
				report.Items = append(report.Items, ProofVerificationItem{
					Kind: "child_rollup", Name: swarmID, Verified: false,
					Error: fmt.Sprintf("rollup child_status %q does not match swarm status %q", expectedRollup.ChildStatus, snap.Status),
				})
			} else if covErr := verifyRollupGoalPlanCoverage(plan, expectedRollup); covErr != nil {
				report.AllVerified = false
				report.Items = append(report.Items, ProofVerificationItem{
					Kind: "child_rollup_coverage", Name: swarmID, Verified: false, Error: covErr.Error(),
				})
			} else {
				verifiedRollupPubs = pubs
				report.Items = append(report.Items, ProofVerificationItem{
					Kind: "child_rollup", Name: swarmID, ID: expectedRollup.DescendantWorkersDigest, Verified: true,
				})
			}
		}

		// Cross-tree witness disjointness across BOTH PublicID AND ConversationID!
		if crossErr := checkCrossTreeDisjointnessWithPubs(snap, expectedRollup, verifiedRollupPubs, vctx.ancestorWitPubs, vctx.ancestorWitConvs); crossErr != nil {
			report.CrossTreeIndependent = false
			report.AllVerified = false
			report.Items = append(report.Items, ProofVerificationItem{
				Kind: "cross_tree_independence", Name: swarmID, Verified: false, Error: crossErr.Error(),
			})
		}
	}

	// Verify every child swarm linked from tasks in this swarm.
	for _, tn := range snap.TaskOrder {
		t := snap.Tasks[tn]
		if t == nil || len(t.ChildSwarmIDs) == 0 {
			continue
		}
		if t.Result == nil {
			report.AllVerified = false
			report.Items = append(report.Items, ProofVerificationItem{
				Kind: "child_parent_task", Name: t.Name, Verified: false, Error: "parent task with child swarms is not finalized",
			})
			continue
		}
		claimV3, ok := vault.ClaimV3(taskResultProtocolID(t))
		if !ok {
			report.AllVerified = false
			continue
		}
		ho, hErr := stores.Coordination.ExportHandoffV3(claimV3, t.Result.Head, nex.TrustedSoDContextV3{RequireCausalSoD: claimV3.RequireCausalSoD})
		if hErr != nil {
			report.AllVerified = false
			continue
		}
		manifest, termArts := extractManifestFromHandoffV3(ho)

		// Collect parent task's witness PublicIDs AND ConversationIDs to pass downward.
		var witPubs []string
		var witConvs []string
		for _, st := range ho.Spec.Stages {
			witPubs = append(witPubs, st.AllowedWitnesses...)
		}
		for _, stExec := range ho.Transcript.Stages {
			for _, rv := range stExec.Reviews {
				if rv.ReviewerID != "" {
					witPubs = append(witPubs, rv.ReviewerID)
				}
			}
		}
		for _, wn := range t.RequiredWitnesses {
			if wm := snap.Members[wn]; wm != nil {
				if wm.PublicID != "" {
					witPubs = append(witPubs, wm.PublicID)
				}
				if wm.ConversationID != "" {
					witConvs = append(witConvs, wm.ConversationID)
				}
			}
		}
		for _, rv := range t.Reviews {
			if rv.WitnessID != "" {
				witPubs = append(witPubs, rv.WitnessID)
			}
			if wm := snap.Members[rv.Witness]; wm != nil && wm.ConversationID != "" {
				witConvs = append(witConvs, wm.ConversationID)
			}
		}
		childCtx := vctx.cloneWithWitnesses(witPubs, witConvs)

		for _, childID := range t.ChildSwarmIDs {
			rollup, rollupDigest, remoteArchiveDigest, pinErr := verifyParentTaskChildRollupPin(snap.SwarmID, t, childID, manifest, termArts, t.ReportAttestation, arts, len(t.ChildSwarmIDs) == 1)
			if pinErr != nil {
				report.AllVerified = false
				report.Items = append(report.Items, ProofVerificationItem{
					Kind: "child_rollup_pin", Name: childID, Verified: false, Error: pinErr.Error(),
				})
				continue
			}

			// Check if child is local or remote (verified 100% offline via RemoteChildProofArchive).
			var childRep *SwarmProofReport
			if _, localErr := m.getLiveShallow(childID); localErr == nil {
				childRep, err = m.verifyLocalSwarmTreeNode(childID, &ho, rollup, childCtx)
				if err != nil {
					return nil, err
				}
			} else {
				childRep = verifyRemoteChildProofArchiveOffline(childID, &ho, rollup, rollupDigest, remoteArchiveDigest, arts, nil, childCtx)
			}

			if childRep != nil {
				report.Children = append(report.Children, childRep)
				if !childRep.AllVerified {
					report.AllVerified = false
				}
				if !childRep.DelegationVerified {
					report.DelegationVerified = false
				}
				if !childRep.CrossTreeIndependent {
					report.CrossTreeIndependent = false
				}
			}
		}
	}

	return report, nil
}

func verifyParentTaskChildRollupPin(
	parentSwarmID string,
	t *TaskRecord,
	childID string,
	manifest *nex.EvidenceManifest,
	termArts []nex.TaskArtifact,
	workAtt *nex.ExecutionAttestation,
	parentArts *ArtifactStore,
	singleChild bool,
) (rollup *ChildSwarmProofRollup, rollupDigest string, remoteArchiveDigest string, err error) {
	if manifest == nil {
		return nil, "", "", fmt.Errorf("parent task %q missing Terminal.Manifest for child %s", t.Name, childID)
	}
	wantSlot := "child_rollup:" + childID
	wantArchSlot := "remote_proof_archive:" + childID
	for _, out := range manifest.Outputs {
		if out.Name == wantSlot {
			rollupDigest = out.Ref.Digest
		}
		if out.Name == wantArchSlot {
			remoteArchiveDigest = out.Ref.Digest
		}
	}
	if rollupDigest == "" {
		return nil, "", "", fmt.Errorf("parent task %q Manifest.Outputs missing %q", t.Name, wantSlot)
	}
	if !slices.ContainsFunc(termArts, func(a nex.TaskArtifact) bool { return a.Digest == rollupDigest }) {
		return nil, "", "", fmt.Errorf("parent task %q Terminal.Artifacts missing child rollup digest %s", t.Name, rollupDigest)
	}
	if singleChild {
		if workAtt == nil || workAtt.MetadataHash != rollupDigest {
			got := ""
			if workAtt != nil {
				got = workAtt.MetadataHash
			}
			return nil, "", "", fmt.Errorf("parent task %q ExecutionAttestation.MetadataHash (%s) != child rollup SHA-256 (%s)", t.Name, got, rollupDigest)
		}
	} else if workAtt == nil || workAtt.MetadataHash == "" {
		return nil, "", "", fmt.Errorf("parent task %q missing ExecutionAttestation.MetadataHash for child rollups", t.Name)
	}

	raw, err := parentArts.GetByDigest(rollupDigest)
	if err != nil {
		return nil, "", "", fmt.Errorf("load/verify child rollup artifact %s: %w", rollupDigest, err)
	}
	var parsed ChildSwarmProofRollup
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, "", "", fmt.Errorf("unmarshal child rollup %s: %w", rollupDigest, err)
	}
	if parsed.ChildSwarmID != childID || parsed.ParentSwarmID != parentSwarmID || parsed.ParentTaskID != t.TaskID {
		return nil, "", "", fmt.Errorf("child rollup mismatch: child=%s parent_swarm=%s parent_task_id=%s (want child=%s parent_swarm=%s task_id=%s)",
			parsed.ChildSwarmID, parsed.ParentSwarmID, parsed.ParentTaskID, childID, parentSwarmID, t.TaskID)
	}
	return &parsed, rollupDigest, remoteArchiveDigest, nil
}

func verifyRollupGoalPlanCoverage(plan nex.GoalPlan, rollup *ChildSwarmProofRollup) error {
	return lineage.VerifyRollupGoalPlanCoverage(plan, rollup)
}

func checkCrossTreeDisjointness(snap *SwarmSnapshot, rollup *ChildSwarmProofRollup, ancWitPubs, ancWitConvs map[string]bool) error {
	return lineage.CheckCrossTreeDisjointness(snap, rollup, ancWitPubs, ancWitConvs)
}

func checkCrossTreeDisjointnessWithPubs(snap *SwarmSnapshot, rollup *ChildSwarmProofRollup, rollupPubs []string, ancWitPubs, ancWitConvs map[string]bool) error {
	return lineage.CheckCrossTreeDisjointnessWithPubs(snap, rollup, rollupPubs, ancWitPubs, ancWitConvs)
}

func verifyRemoteChildProofArchiveOffline(
	childID string,
	parentHandoff *nex.TaskHandoffV3,
	expectedRollup *ChildSwarmProofRollup,
	rollupDigest string,
	remoteArchiveDigest string,
	parentArts *ArtifactStore,
	inlineArchive *RemoteChildProofArchive,
	vctx *treeVerifyContext,
) *SwarmProofReport {
	rep := &SwarmProofReport{
		SwarmID:              childID,
		AllVerified:          true,
		DelegationVerified:   true,
		CrossTreeIndependent: true,
		VerifiedAtUTC:        time.Now().UTC(),
	}
	fail := func(kind, name, msg string) *SwarmProofReport {
		rep.AllVerified = false
		rep.Items = append(rep.Items, ProofVerificationItem{Kind: kind, Name: name, Verified: false, Error: msg})
		rep.TotalChecked++
		return rep
	}

	if vctx.visited[childID] {
		return fail("cycle", childID, "cycle detected in remote child archive")
	}
	vctx.visited[childID] = true

	var arch *RemoteChildProofArchive
	if inlineArchive != nil {
		arch = inlineArchive
	} else {
		if remoteArchiveDigest == "" {
			return fail("remote_proof_archive", childID, "missing RemoteProofBundleSHA256 for non-local child swarm")
		}
		gzBytes, err := parentArts.GetByDigest(remoteArchiveDigest)
		if err != nil {
			return fail("remote_proof_archive", childID, fmt.Sprintf("load/verify RemoteChildProofArchive %s: %v", remoteArchiveDigest, err))
		}
		parsed, err := decodeRemoteChildProofArchive(gzBytes)
		if err != nil {
			return fail("remote_proof_archive", childID, err.Error())
		}
		arch = parsed
	}

	if arch.ChildSwarmID != childID || arch.DelegationGrant == nil || arch.GoalPlan == nil || arch.Rollup == nil {
		return fail("remote_proof_archive", childID, "incomplete RemoteChildProofArchive (missing grant, goal_plan, or rollup)")
	}
	rep.GoalID = arch.Rollup.ChildGoalID
	rep.PlanHead = arch.Rollup.ChildPlanHead

	// Verify archive's rollup matches expectedRollup pinned by parent.
	if expectedRollup != nil {
		if nex.Hash(*arch.Rollup) != nex.Hash(*expectedRollup) {
			return fail("remote_rollup", childID, "RemoteChildProofArchive rollup does not match parent-pinned rollup")
		}
	}

	// Verify DelegationGrant + GrantChain + single-planner + ConstraintsHash binding.
	grant := arch.DelegationGrant
	grantHash := DelegationGrantHash(*grant)
	if err := verifyGrantChain(arch.GrantChain, grant, vctx.rootAuthorityPub, time.Time{}); err != nil {
		rep.DelegationVerified = false
		return fail("delegation_grant", childID, err.Error())
	}
	if parentHandoff != nil {
		if grant.ParentAuthority != parentHandoff.Task.Authority.ID() {
			rep.DelegationVerified = false
			return fail("delegation_grant", childID, fmt.Sprintf("grant parent_authority %s != parent authority %s", grant.ParentAuthority, parentHandoff.Task.Authority.ID()))
		}
		if grant.DelegatePubID != parentHandoff.Claim.WorkerID {
			rep.DelegationVerified = false
			return fail("delegation_grant", childID, fmt.Sprintf("grant delegate_pub_id %s != parent Claim.WorkerID %s", grant.DelegatePubID, parentHandoff.Claim.WorkerID))
		}
	}
	if err := nex.VerifyGoalPlan(*arch.GoalPlan, arch.Rollup.ChildGoalID, arch.Rollup.ChildPlanHead); err != nil {
		return fail("goal_plan", childID, fmt.Sprintf("remote VerifyGoalPlan failed: %v", err))
	}
	if arch.GoalPlan.Spec.ConstraintsHash != grantHash {
		rep.DelegationVerified = false
		return fail("goal_plan", childID, fmt.Sprintf("remote GoalSpec.ConstraintsHash %s != DelegationGrantHash %s", arch.GoalPlan.Spec.ConstraintsHash, grantHash))
	}
	if len(arch.GoalPlan.Spec.Planners) != 1 || arch.GoalPlan.Spec.Planners[0].ID() != grant.DelegatePubID {
		rep.DelegationVerified = false
		return fail("goal_plan", childID, "remote GoalSpec.Planners must contain solely DelegatePubID")
	}
	rep.GoalPlanVerified = true
	rep.Items = append(rep.Items, ProofVerificationItem{Kind: "goal_plan", Name: "goal_plan", ID: rep.GoalID, Head: rep.PlanHead, Verified: true})
	rep.TotalChecked++

	// Verify signed rollup + GoalPlan 100% coverage.
	if err := verifyChildSwarmProofRollup(arch.Rollup, arch.GoalPlan.Spec.Planners[0]); err != nil {
		return fail("child_rollup", childID, err.Error())
	}
	if err := verifyRollupGoalPlanCoverage(*arch.GoalPlan, arch.Rollup); err != nil {
		return fail("child_rollup_coverage", childID, err.Error())
	}

	// Verify every exported TaskHandoffV3 offline.
	handoffByTaskID := make(map[string]nex.TaskHandoffV3, len(arch.TaskHandoffs))
	for _, ho := range arch.TaskHandoffs {
		tid := ho.Task.ID()
		rHash := nex.Hash(ho.Result)
		if _, _, err := nex.VerifyTaskHandoffV3(ho, nex.TaskHandoffV3Pins{
			ExpectedTaskID:     tid,
			ExpectedResultHash: rHash,
			ExpectedGoalID:     arch.Rollup.ChildGoalID,
			SoDContext:         nex.TrustedSoDContextV3{RequireCausalSoD: ho.Claim.RequireCausalSoD},
		}); err != nil {
			fail("task_handoff", tid, err.Error())
			continue
		}
		handoffByTaskID[tid] = ho
		rep.Items = append(rep.Items, ProofVerificationItem{Kind: "task_handoff", Name: ho.Task.Nonce, ID: tid, Head: ho.Result.Head, Outcome: string(ho.Result.Outcome), Verified: true})
		rep.TotalChecked++
	}
	// Ensure every DirectLeafHandoff in rollup was verified in archive.TaskHandoffs.
	for _, leaf := range arch.Rollup.DirectLeafHandoffs {
		ho, ok := handoffByTaskID[leaf.TaskID]
		if !ok || nex.Hash(ho.Result) != leaf.ResultHash {
			fail("task_handoff", leaf.TaskName, fmt.Sprintf("missing or mismatched exported TaskHandoffV3 for %s", leaf.TaskID))
		}
	}

	// Verify every exported V3AccordExportBundle offline.
	accordByID := make(map[string]nex.V3AccordVerifiedResult, len(arch.AccordBundles))
	for _, ab := range arch.AccordBundles {
		res, err := nex.VerifyV3AccordBundle(ab, "", "", nex.TrustedSoDContextV3{})
		if err != nil {
			fail("accord_bundle", "accord", err.Error())
			continue
		}
		accordByID[res.AccordID] = res
		rep.Items = append(rep.Items, ProofVerificationItem{Kind: "accord_bundle", Name: res.AccordID, ID: res.AccordID, Head: res.Head, Verified: true})
		rep.TotalChecked++
	}
	for _, ar := range arch.Rollup.AccordBundles {
		res, ok := accordByID[ar.AccordID]
		if !ok || res.Head != ar.Head {
			fail("accord_bundle", ar.GateID, fmt.Sprintf("missing or head-mismatched exported V3AccordExportBundle for %s", ar.AccordID))
		}
	}

	// Cross-tree witness disjointness (BOTH PublicID and ConversationID).
	if crossErr := checkCrossTreeDisjointness(nil, arch.Rollup, vctx.ancestorWitPubs, vctx.ancestorWitConvs); crossErr != nil {
		rep.CrossTreeIndependent = false
		fail("cross_tree_independence", childID, crossErr.Error())
	}

	// Recursively verify nested remote archives.
	for _, sub := range arch.Rollup.DirectChildRollups {
		nestedArch, ok := arch.NestedArchives[sub.ChildSwarmID]
		if !ok {
			fail("nested_remote_archive", sub.ChildSwarmID, "missing nested archive inside RemoteChildProofArchive")
			continue
		}
		var subParentHO *nex.TaskHandoffV3
		if nestedArch.Rollup != nil {
			if ho, found := handoffByTaskID[nestedArch.Rollup.ParentTaskID]; found {
				hoCp := ho
				subParentHO = &hoCp
			}
		}
		var extraWits []string
		if subParentHO != nil {
			for _, st := range subParentHO.Spec.Stages {
				extraWits = append(extraWits, st.AllowedWitnesses...)
			}
		}
		subCtx := vctx.cloneWithWitnesses(extraWits, nil)
		subRep := verifyRemoteChildProofArchiveOffline(sub.ChildSwarmID, subParentHO, nestedArch.Rollup, sub.RollupArtifactSHA256, "", parentArts, &nestedArch, subCtx)
		rep.Children = append(rep.Children, subRep)
		if !subRep.AllVerified {
			rep.AllVerified = false
		}
		if !subRep.DelegationVerified {
			rep.DelegationVerified = false
		}
		if !subRep.CrossTreeIndependent {
			rep.CrossTreeIndependent = false
		}
	}
	return rep
}

// --- Tree Summary Projection for Server / CLI (GET /api/swarms/{id}/tree) ---

// BuildSwarmTreeSummary constructs the nested SwarmTreeNode hierarchy for swarmID
// in ascending depth order without holding nested swarm locks.
func (m *Manager) BuildSwarmTreeSummary(swarmID string) (*SwarmTreeNode, error) {
	visited := make(map[string]bool)
	return m.buildSwarmTreeNode(swarmID, visited)
}

func (m *Manager) buildSwarmTreeNode(swarmID string, visited map[string]bool) (*SwarmTreeNode, error) {
	if visited[swarmID] {
		return nil, fmt.Errorf("cycle in swarm tree at %q", swarmID)
	}
	visited[swarmID] = true

	ls, err := m.getLiveRaw(swarmID)
	if err != nil {
		return nil, err
	}

	var sum SwarmSummary
	var lin *SwarmLineage
	var budget *TreeBudget
	var childIDs []string
	var tracker *rootTreeTracker

	if lv := ls.lightView.Load(); lv != nil {
		sum = lv.Summary
		lin = cloneSwarmLineagePtr(lv.Lineage)
		budget = cloneTreeBudgetPtr(lv.Budget)
		if lv.Lineage != nil {
			childIDs = slices.Clone(lv.Lineage.ChildSwarmIDs)
		}
		tracker = ls.treeTracker
	} else {
		if err := m.ensureSnapshotHydrated(ls); err != nil {
			return nil, err
		}
		if err := m.rlockHydrated(ls); err != nil {
			return nil, err
		}
		st := ls.aggregate.Metadata()
		if st.Lineage != nil {
			childIDs = slices.Clone(st.Lineage.ChildSwarmIDs)
		}
		sum = ls.aggregate.Summary(ls.depth)
		lin = cloneSwarmLineage(st.Lineage)
		budget = cloneTreeBudget(st.Budget)
		tracker = ls.treeTracker
		ls.mu.RUnlock()
	}

	var budgetPct float64
	if tracker != nil {
		budget, budgetPct = lineage.ProjectTreeNodeBudget(
			budget,
			sum.Depth,
			true,
			tracker.BudgetSnapshot(),
			tracker.LiveUsedTokens(m.usageTracker),
		)
	}

	node := &SwarmTreeNode{
		Summary:   sum,
		Lineage:   lin,
		Budget:    budget,
		BudgetPct: budgetPct,
	}
	for _, cid := range childIDs {
		if childNode, cErr := m.buildSwarmTreeNode(cid, visited); cErr == nil && childNode != nil {
			node.Children = append(node.Children, childNode)
		}
	}
	return node, nil
}

// --- Blueprint §7.5 CausalSoD Fork-Taint & Transitive SubLease Lineage Helpers ---

func areConversationsForkTainted(members map[string]*MemberRecord, convA, convB string) bool {
	return lineage.AreConversationsForkTainted(members, convA, convB)
}

// CollectSubLeaseDelegatorEdges derives deduplicated Blueprint §7.5 SubLeaseEdge
// records from snap.Lineage (GrantChain delegate hops, ParentLease, and
// ParentCoordinatorID) and active/completed task SubLease links.
// When stageID is empty, emitted edges apply globally across all stages in a
// nex.CausalSoDGraph; when non-empty, edges are scoped to stageID.
func CollectSubLeaseDelegatorEdges(snap *SwarmSnapshot, stageID string) []nex.SubLeaseEdge {
	return lineage.CollectSubLeaseDelegatorEdges(snap, stageID)
}

// CollectTreeLineageActorsAndEdges walks from swarmID up ParentSwarmID to the
// root swarm (one lock at a time) and collects all registered ActorIdentity
// records (with full Ed25519 public keys and ConvID/ForkSourceConvID/ForkRootConvID
// metadata), nex.Public map, and deduplicated transitive SubLeaseEdges.
func (m *Manager) CollectTreeLineageActorsAndEdges(swarmID, stageID string) ([]nex.ActorIdentity, map[string]nex.Public, []nex.SubLeaseEdge, error) {
	if m == nil {
		return nil, nil, nil, errors.New("nil swarm manager")
	}
	var chain []*SwarmSnapshot
	var vaults []*KeyVault
	var poolVaults []*KeyVault

	visited := make(map[string]bool)
	curID := strings.TrimSpace(swarmID)
	for curID != "" {
		if visited[curID] {
			return nil, nil, nil, fmt.Errorf("cycle in swarm lineage at %q", curID)
		}
		visited[curID] = true

		ls, err := m.getLiveShallow(curID)
		if err != nil {
			break
		}
		if err := m.ensureVaultAndArtifacts(ls); err != nil {
			return nil, nil, nil, err
		}
		if err := m.rlockHydrated(ls); err != nil {
			return nil, nil, nil, err
		}
		snap := ls.snapshotLocked()
		v := ls.vault
		pv := ls.verifierPoolVault
		ls.mu.RUnlock()

		chain = append(chain, snap)
		vaults = append(vaults, v)
		poolVaults = append(poolVaults, pv)

		if snap.Lineage != nil && strings.TrimSpace(snap.Lineage.ParentSwarmID) != "" {
			curID = strings.TrimSpace(snap.Lineage.ParentSwarmID)
		} else {
			curID = ""
		}
	}
	if len(chain) == 0 {
		return nil, nil, nil, fmt.Errorf("swarm %q not found", swarmID)
	}

	// Process root-to-leaf so root @coordinator IsCoordinator=true takes precedence
	// without promoting intermediate delegated child coordinators.
	actorByID := make(map[string]nex.ActorIdentity)
	actorOrder := make([]string, 0, 16)
	pubsByID := make(map[string]nex.Public)
	var allEdges []nex.SubLeaseEdge
	edgeSeen := make(map[string]bool)

	for i := len(chain) - 1; i >= 0; i-- {
		snap := chain[i]
		v := vaults[i]
		pv := poolVaults[i]
		isRoot := snap.Lineage == nil || strings.TrimSpace(snap.Lineage.ParentSwarmID) == ""

		memberNames := make([]string, 0, len(snap.Members))
		for name := range snap.Members {
			memberNames = append(memberNames, name)
		}
		sort.Strings(memberNames)

		for _, name := range memberNames {
			mem := snap.Members[name]
			if mem == nil {
				continue
			}
			mv := v
			if mem.Inherited && pv != nil {
				mv = pv
			}
			var pub nex.Public
			var hasPub bool
			if mv != nil {
				if p, ok, pErr := mv.PublicKey(mem.Name); pErr == nil && ok {
					pub = p
					hasPub = true
				}
			}
			actorID := strings.TrimSpace(mem.PublicID)
			if hasPub {
				if actorID != "" && actorID != pub.ID() {
					return nil, nil, nil, fmt.Errorf("member @%s public_id %q does not match vaulted Ed25519 key %q", mem.Name, actorID, pub.ID())
				}
				actorID = pub.ID()
			}
			if actorID == "" {
				continue
			}
			fam := strings.ToLower(strings.TrimSpace(mem.ModelFamily))
			if fam == "" && (mem.ModelLabel != "" || mem.ModelEnum != "" || mem.ModelRequested != "") {
				fam = inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
			}
			var pubKey ed25519.PublicKey
			if hasPub && len(pub.Signing) == ed25519.PublicKeySize {
				pubKey = append(ed25519.PublicKey(nil), pub.Signing...)
				pubsByID[actorID] = nex.Public{
					Signing:    slices.Clone(pub.Signing),
					Encryption: slices.Clone(pub.Encryption),
				}
			}
			isCoord := isRoot && mem.Role == RoleCoordinator

			if prev, exists := actorByID[actorID]; exists {
				// Merge fork metadata & pubkey if previously unseen without stripping existing fields.
				if len(prev.PubKey) == 0 && len(pubKey) == ed25519.PublicKeySize {
					prev.PubKey = pubKey
				}
				if prev.ModelFamily == "" && fam != "" {
					prev.ModelFamily = fam
				}
				if prev.ConvID == "" && mem.ConversationID != "" {
					prev.ConvID = strings.TrimSpace(mem.ConversationID)
				}
				if prev.ForkSourceConvID == "" && mem.ForkSourceConvID != "" {
					prev.ForkSourceConvID = strings.TrimSpace(mem.ForkSourceConvID)
				}
				if prev.ForkRootConvID == "" && mem.ForkRootConvID != "" {
					prev.ForkRootConvID = strings.TrimSpace(mem.ForkRootConvID)
				}
				if isCoord {
					prev.IsCoordinator = true
				}
				actorByID[actorID] = prev
			} else {
				actorOrder = append(actorOrder, actorID)
				actorByID[actorID] = nex.ActorIdentity{
					ID:               actorID,
					PubKey:           pubKey,
					ModelFamily:      fam,
					ConvID:           strings.TrimSpace(mem.ConversationID),
					ForkSourceConvID: strings.TrimSpace(mem.ForkSourceConvID),
					ForkRootConvID:   strings.TrimSpace(mem.ForkRootConvID),
					IsCoordinator:    isCoord,
				}
			}
		}

		if v != nil {
			if dPub, ok, dErr := v.PublicKey(subleaseDeciderVaultKey); dErr == nil && ok && len(dPub.Signing) == ed25519.PublicKeySize && dPub.Validate() == nil {
				if dID := dPub.ID(); dID != "" {
					if _, hasPub := pubsByID[dID]; !hasPub {
						pubsByID[dID] = nex.Public{
							Signing:    slices.Clone(dPub.Signing),
							Encryption: slices.Clone(dPub.Encryption),
						}
					}
					if prev, exists := actorByID[dID]; exists {
						if len(prev.PubKey) == 0 {
							prev.PubKey = slices.Clone(dPub.Signing)
							actorByID[dID] = prev
						}
					} else {
						actorOrder = append(actorOrder, dID)
						actorByID[dID] = nex.ActorIdentity{
							ID:            dID,
							PubKey:        slices.Clone(dPub.Signing),
							IsCoordinator: false,
						}
					}
				}
			}
		}

		for _, e := range CollectSubLeaseDelegatorEdges(snap, stageID) {
			k := e.ChildActorID + "|" + e.DelegatorActorID + "|" + e.StageID
			if !edgeSeen[k] {
				edgeSeen[k] = true
				allEdges = append(allEdges, e)
			}
		}
	}

	actors := make([]nex.ActorIdentity, 0, len(actorOrder))
	for _, id := range actorOrder {
		actors = append(actors, actorByID[id])
	}
	return actors, pubsByID, allEdges, nil
}
