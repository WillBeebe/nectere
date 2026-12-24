package swarm

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/governance"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lineage"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

// --- Signed Merkle-Shallow ChildSwarmProofRollup & RemoteChildProofArchive ---

func rollupPreimage(r ChildSwarmProofRollup) ChildSwarmProofRollup { return lineage.RollupPreimage(r) }

func sortUniqueStrings(in []string) []string { return lineage.SortUniqueStrings(in) }

func populateChildRollupDescendantWorkers(rollup *ChildSwarmProofRollup, sortedPubs []string, stores ...*ArtifactStore) error {
	return lineage.PopulateChildRollupDescendantWorkers(rollup, sortedPubs, stores...)
}

func verifyChildSwarmProofRollup(rollup *ChildSwarmProofRollup, childCoordPub nex.Public) error {
	return lineage.VerifyChildSwarmProofRollup(rollup, childCoordPub)
}

func verifyChildSwarmProofRollupWithArtifacts(rollup *ChildSwarmProofRollup, childCoordPub nex.Public, stores ...*ArtifactStore) ([]string, error) {
	return lineage.VerifyChildSwarmProofRollupWithArtifacts(rollup, childCoordPub, stores...)
}

func (m *Manager) loadHydratedSnap(swarmID string) (*liveSwarm, *SwarmSnapshot, *KeyVault, *KeyVault, *ArtifactStore, error) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	if err := m.ensureVaultAndArtifacts(ls); err != nil {
		return ls, nil, nil, nil, nil, err
	}
	if err := m.rlockHydrated(ls); err != nil {
		return ls, nil, nil, nil, nil, err
	}
	snap, v, pv, arts := ls.snapshotLocked(), ls.vault, ls.verifierPoolVault, ls.artifacts
	ls.mu.RUnlock()
	return ls, snap, v, pv, arts, nil
}

func exportTaskHandoffV3(vault *KeyVault, stores *NexumStores, protoID, head string) (nex.TaskHandoffV3, bool, error) {
	claimV3, ok := vault.ClaimV3(protoID)
	if !ok {
		return nex.TaskHandoffV3{}, false, nil
	}
	ho, err := stores.Coordination.ExportHandoffV3(claimV3, head, nex.TrustedSoDContextV3{RequireCausalSoD: claimV3.RequireCausalSoD})
	return ho, true, err
}

func parseAndMatchChildRollup(raw []byte, childID, parentSwarmID, parentTaskID string) (*ChildSwarmProofRollup, error) {
	var parsed ChildSwarmProofRollup
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, err
	}
	if parsed.ChildSwarmID != childID || parsed.ParentSwarmID != parentSwarmID || parsed.ParentTaskID != parentTaskID {
		return nil, fmt.Errorf("child rollup mismatch: child=%s parent_swarm=%s parent_task_id=%s (want child=%s parent_swarm=%s task_id=%s)",
			parsed.ChildSwarmID, parsed.ParentSwarmID, parsed.ParentTaskID, childID, parentSwarmID, parentTaskID)
	}
	return &parsed, nil
}

func selectRollupAccords(snap *SwarmSnapshot) ([]*AccordRecord, error) {
	var out []*AccordRecord
	for start := 0; start < len(snap.AccordOrder); start += 256 {
		chunkIDs := snap.AccordOrder[start:min(start+256, len(snap.AccordOrder))]
		isNil, isOpen, isV3, isExp := make([]bool, len(chunkIDs)), make([]bool, len(chunkIDs)), make([]bool, len(chunkIDs)), make([]bool, len(chunkIDs))
		for i, gid := range chunkIDs {
			if ac := snap.Accords[gid]; ac == nil {
				isNil[i] = true
			} else {
				isOpen[i], isV3[i], isExp[i] = ac.Phase == nex.AccordPhaseOpen, IsV3AccordPrivacy(ac.Privacy), ac.Phase == nex.AccordPhaseExpired
			}
		}
		fOut, fErr := governance.TryAppSelectRollupAccords(isNil, isOpen, isV3, isExp)
		if fErr != nil || fOut.ErrCode != 0 {
			return nil, fmt.Errorf("select rollup accords: err=%v code=%d", fErr, fOut.ErrCode)
		}
		for _, idx := range fOut.IncludedIndices {
			out = append(out, snap.Accords[chunkIDs[idx]])
		}
	}
	return out, nil
}

// buildChildSwarmProofRollup constructs and Ed25519-signs a Merkle-shallow
// ChildSwarmProofRollup for a terminal child swarm (O(direct children)).
func (m *Manager) buildChildSwarmProofRollup(parentSwarmID, parentTaskName, parentTaskID string, parentGen uint64, childSwarmID string) (retRollup *ChildSwarmProofRollup, retRaw []byte, retErr error) {
	start := time.Now()
	defer func() { emitLineageCryptoOutcome("rollup_seal", time.Since(start), retErr == nil) }()
	childLS, snap, vault, _, childArts, err := m.loadHydratedSnap(childSwarmID)
	if err != nil {
		return nil, nil, err
	}
	if err := lineage.ValidateRollupParentBinding(snap, childSwarmID, parentSwarmID, parentTaskName, parentTaskID, parentGen); err != nil {
		return nil, nil, err
	}
	var directLeaves []RollupHandoffRef
	var directChildren []ChildRollupRef
	var accords []RollupAccordRef
	var workerPubs, workerConvs []string
	addWorker := func(mem *MemberRecord) {
		if mem != nil {
			if mem.PublicID != "" {
				workerPubs = append(workerPubs, mem.PublicID)
			}
			if mem.ConversationID != "" {
				workerConvs = append(workerConvs, mem.ConversationID)
			}
		}
	}
	for _, mem := range snap.Members {
		if mem != nil && (mem.Role == RoleCoordinator || IsWorkerLikeRole(mem.Role)) {
			addWorker(mem)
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
				addWorker(am)
			}
			var witPubs []string
			for _, wn := range t.RequiredWitnesses {
				if wm := snap.Members[wn]; wm != nil && wm.PublicID != "" {
					witPubs = append(witPubs, wm.PublicID)
				}
			}
			directLeaves = append(directLeaves, RollupHandoffRef{
				TaskName: t.Name, TaskID: t.TaskID, ProtocolID: t.ProtocolID, Generation: t.Generation, Head: t.Result.Head,
				Outcome: t.Result.Outcome, ResultHash: nex.Hash(*t.Result), WorkerPubID: workerPubID, WitnessPubIDs: witPubs,
			})
		}
		for _, subID := range t.ChildSwarmIDs {
			var subRollup *ChildSwarmProofRollup
			var subRollupSHA, subRemoteArchiveSHA string
			if ref, ok := t.Artifacts["child_rollup:"+subID]; ok && ref.Digest != "" {
				subRollupSHA = ref.Digest
				if raw, rErr := childArts.GetByDigest(ref.Digest); rErr == nil {
					subRollup, _ = parseAndMatchChildRollup(raw, subID, childSwarmID, t.TaskID)
				}
			}
			if ref, ok := t.Artifacts["remote_proof_archive:"+subID]; ok && ref.Digest != "" {
				subRemoteArchiveSHA = ref.Digest
			}
			if subRollup == nil {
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
					ChildSwarmID: subRollup.ChildSwarmID, ChildGoalID: subRollup.ChildGoalID, ChildPlanHead: subRollup.ChildPlanHead,
					ChildStatus: subRollup.ChildStatus, RollupArtifactSHA256: subRollupSHA, RemoteProofBundleSHA256: subRemoteArchiveSHA,
					LeafCount: len(subRollup.DirectLeafHandoffs), ResourceTotals: subRollup.ResourceTotals,
				})
				workerPubs, workerConvs = append(workerPubs, subRollup.DescendantWorkerPubIDs...), append(workerConvs, subRollup.DescendantWorkerConvIDs...)
			}
		}
	}
	selectedAccords, selErr := selectRollupAccords(snap)
	if selErr != nil {
		return nil, nil, selErr
	}
	for _, ac := range selectedAccords {
		winner := ""
		if ac.Outcome != nil {
			winner = ac.Outcome.WinningOptionID
		}
		accords = append(accords, RollupAccordRef{GateID: ac.GateID, AccordID: ac.AccordID, Head: ac.Head, Phase: ac.Phase, WinningOptionID: winner, Sealed: IsV3AccordPrivacy(ac.Privacy)})
	}
	sortedPubs, sortedConvs := sortUniqueStrings(workerPubs), sortUniqueStrings(workerConvs)
	if len(sortedPubs) > maxDescendantWorkersV2Count {
		return nil, nil, fmt.Errorf("descendant workers (%d) exceeds v2 ceiling %d", len(sortedPubs), maxDescendantWorkersV2Count)
	}
	var localTokens, remoteTokens uint64
	if m.usageTracker != nil && len(sortedConvs) > 0 {
		localTokens = m.usageTracker.TotalTokensForConvs(sortedConvs)
	}
	if childLS.treeTracker != nil && len(sortedConvs) > 0 {
		remoteTokens = childLS.treeTracker.RemoteTokensForConvs(sortedConvs)
	}
	rollup := &ChildSwarmProofRollup{
		Version: 1, ParentSwarmID: snap.Lineage.ParentSwarmID, ParentTaskName: snap.Lineage.ParentTaskName,
		ParentTaskID: snap.Lineage.ParentTaskID, ParentGeneration: snap.Lineage.ParentGeneration,
		DelegationGrantHash: snap.Lineage.DelegationGrantHash, ChildSwarmID: snap.SwarmID,
		ChildGoalID: snap.NexumGoalID, ChildPlanHead: snap.NexumPlanHead, ChildStatus: snap.Status,
		DirectLeafHandoffs: directLeaves, DirectChildRollups: directChildren, AccordBundles: accords,
		DescendantWorkerConvIDs: sortedConvs,
		ResourceTotals:          model.ResourceUse{Resource: "tokens", Used: lineage.ProjectRollupTokenTotal(localTokens, remoteTokens, directChildren)},
		SealedAtUTC:             m.nowForLineage().UTC().Format(time.RFC3339Nano),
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
	childLS, snap, vault, _, childArts, err := m.loadHydratedSnap(childSwarmID)
	if err != nil {
		return nil, nil, "", err
	}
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
		ho, ok, hErr := exportTaskHandoffV3(vault, stores, taskResultProtocolID(t), t.Result.Head)
		if !ok {
			return nil, nil, "", fmt.Errorf("missing V3 claim proof for child task %q", tn)
		}
		if hErr != nil {
			return nil, nil, "", fmt.Errorf("export child TaskHandoffV3 %q: %w", tn, hErr)
		}
		handoffs = append(handoffs, ho)
	}
	selectedAccords, selErr := selectRollupAccords(snap)
	if selErr != nil {
		return nil, nil, "", selErr
	}
	accordBundles := make([]nex.V3AccordExportBundle, 0, len(selectedAccords))
	for _, ac := range selectedAccords {
		b, bErr := stores.Accords.ExportBundle(ac.AccordID)
		if bErr != nil {
			return nil, nil, "", fmt.Errorf("export child V3AccordExportBundle %q: %w", ac.GateID, bErr)
		}
		accordBundles = append(accordBundles, b)
	}

	var nested map[string]RemoteChildProofArchive
	addNestedArchive := func(childID string, gzBytes []byte) {
		if subArch, dErr := decodeRemoteChildProofArchive(gzBytes); dErr == nil {
			if nested == nil {
				nested = make(map[string]RemoteChildProofArchive)
			}
			nested[childID] = *subArch
		}
	}
	for _, subRef := range rollup.DirectChildRollups {
		if subRef.RemoteProofBundleSHA256 != "" {
			if gzBytes, gErr := childArts.GetByDigest(subRef.RemoteProofBundleSHA256); gErr == nil {
				addNestedArchive(subRef.ChildSwarmID, gzBytes)
			}
		} else if _, localErr := m.getLiveShallow(subRef.ChildSwarmID); localErr == nil {
			if subGz, _, eErr := m.ExportRemoteChildProofArchive(subRef.ChildSwarmID); eErr == nil {
				addNestedArchive(subRef.ChildSwarmID, subGz)
			}
		}
	}

	var grant *DelegationGrant
	var grantChain []DelegationGrant
	if snap.Lineage != nil {
		grant, grantChain = cloneDelegationGrant(snap.Lineage.DelegationGrant), slices.Clone(snap.Lineage.GrantChain)
	}
	archive := RemoteChildProofArchive{
		Version: 1, ChildSwarmID: childSwarmID, DelegationGrant: grant, GrantChain: grantChain, Rollup: rollup, GoalPlan: &plan,
		TaskHandoffs: handoffs, AccordBundles: accordBundles, DescendantWorkerPubIDs: slices.Clone(rollup.DescendantWorkerPubIDs),
		DescendantWorkerConvIDs: slices.Clone(rollup.DescendantWorkerConvIDs), NestedArchives: nested,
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
func lookupParentTaskLocked(ls *liveSwarm, rawName, cleanName string) *TaskRecord {
	return cmp.Or(ls.aggregate.Task(cleanName), ls.aggregate.Task(strings.TrimSpace(rawName)))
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
	if parsed.ChildSwarmID != childSwarmID || parsed.ParentSwarmID != parentSwarmID || strings.TrimSpace(parsed.ParentTaskID) == "" {
		return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("invalid remote rollup swarm/task binding for %q", childSwarmID)
	}
	if len(archiveGzip) > 0 {
		arch, err := decodeRemoteChildProofArchive(archiveGzip)
		if err != nil {
			return nex.ArtifactRef{}, nex.ArtifactRef{}, err
		}
		if arch.ChildSwarmID != childSwarmID || arch.Rollup == nil || nex.Hash(*arch.Rollup) != nex.Hash(parsed) {
			return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("remote proof archive mismatch for %q", childSwarmID)
		}
	}
	cleanTask := sanitizeName(parentTaskName)
	parentLS.mu.RLock()
	preT := lookupParentTaskLocked(parentLS, parentTaskName, cleanTask)
	if preT == nil {
		parentLS.mu.RUnlock()
		return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("parent task %q not found in %s", parentTaskName, parentSwarmID)
	}
	expectedTaskID, expectedVersion := preT.TaskID, lifecycle.VersionOf(preT)
	assigneePub, hasAssigneePub := vaultPublicKey(parentLS.vault, preT.Assignee)
	if preT.Assignee == "" {
		assigneePub, hasAssigneePub = nex.Public{}, false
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
	if rollupRef, err = arts.Put(rollupJSON, "application/json"); err != nil {
		return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("store remote rollup artifact: %w", err)
	}
	if len(archiveGzip) > 0 {
		if archiveRef, err = arts.Put(archiveGzip, "application/gzip"); err != nil {
			return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("store remote proof archive artifact: %w", err)
		}
	}
	parentLS.mu.Lock()
	defer parentLS.mu.Unlock()
	t := lookupParentTaskLocked(parentLS, parentTaskName, cleanTask)
	if t == nil {
		return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("parent task %q not found in %s", parentTaskName, parentSwarmID)
	}
	if parsed.ParentTaskID != t.TaskID {
		return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("remote rollup parent_task_id %q != parent task %q (%s)", parsed.ParentTaskID, parentTaskName, t.TaskID)
	}
	attached, attachErr := parentLS.aggregate.AttachChildTaskRollup(t.Name, 0, lifecycle.ChildTaskRollup{Expected: expectedVersion, Rollup: parsed, RollupRef: rollupRef, ArchiveRef: archiveRef})
	if attachErr != nil {
		return nex.ArtifactRef{}, nex.ArtifactRef{}, attachErr
	}
	parentLS.dirtySet.MarkTask(attached.Name)
	_ = parentLS.flushDirtyLocked()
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
	pubMap, convMap := maps.Clone(c.ancestorWitPubs), maps.Clone(c.ancestorWitConvs)
	addAll := func(m map[string]bool, xs []string) {
		for _, x := range xs {
			if x != "" {
				m[x] = true
			}
		}
	}
	addAll(pubMap, extraPubs)
	addAll(convMap, extraConvs)
	return &treeVerifyContext{rootAuthorityPub: c.rootAuthorityPub, ancestorWitPubs: pubMap, ancestorWitConvs: convMap, visited: c.visited, includeRawJSON: c.includeRawJSON}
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

func addTreeProofItem(rep *SwarmProofReport, kind, name, id, errMsg string, incCount bool) {
	if errMsg != "" {
		rep.AllVerified = false
	}
	rep.Items = append(rep.Items, ProofVerificationItem{Kind: kind, Name: name, ID: id, Verified: errMsg == "", Error: errMsg})
	if incCount {
		rep.TotalChecked++
	}
}

func appendChildTreeReport(parent, child *SwarmProofReport) {
	if child == nil {
		return
	}
	parent.Children = append(parent.Children, child)
	if !child.AllVerified {
		parent.AllVerified = false
	}
	if !child.DelegationVerified {
		parent.DelegationVerified = false
	}
	if !child.CrossTreeIndependent {
		parent.CrossTreeIndependent = false
	}
}

func collectTaskWitnessPrincipals(snap *SwarmSnapshot, t *TaskRecord, ho nex.TaskHandoffV3) ([]string, []string) {
	var witPubs, witConvs []string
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
	return witPubs, witConvs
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

	ls, snap, vault, _, arts, err := m.loadHydratedSnap(swarmID)
	if err != nil {
		return nil, err
	}

	stores, _, releaseStores, err := ls.residency.Acquire()
	if err != nil {
		return nil, fmt.Errorf("acquire stores for VerifySwarmTree(%s): %w", swarmID, err)
	}
	defer releaseStores()

	plan, planErr := stores.Goals.View(snap.NexumGoalID)
	if planErr != nil {
		report.GoalPlanVerified, report.AllVerified = false, false
	}

	if parentHandoff != nil {
		if snap.Lineage == nil || snap.Lineage.DelegationGrant == nil {
			report.DelegationVerified = false
			addTreeProofItem(report, "delegation_grant", swarmID, "", "missing DelegationGrant on child swarm", false)
		} else {
			grant := snap.Lineage.DelegationGrant
			grantHash := DelegationGrantHash(*grant)
			var planPtr *nex.GoalPlan
			if planErr == nil {
				planPtr = &plan
			}
			if delErr := lineage.VerifyDelegationBinding(grant, snap.Lineage.GrantChain, vctx.rootAuthorityPub, parentHandoff.Task.Authority.ID(), parentHandoff.Claim.WorkerID, planPtr); delErr != nil {
				report.DelegationVerified = false
				addTreeProofItem(report, "delegation_grant", swarmID, grantHash, delErr.Error(), false)
			} else {
				addTreeProofItem(report, "delegation_grant", swarmID, grantHash, "", false)
			}
		}

		var verifiedRollupPubs []string
		if expectedRollup != nil && planErr == nil && len(plan.Spec.Planners) == 1 {
			if pubs, rErr := verifyChildSwarmProofRollupWithArtifacts(expectedRollup, plan.Spec.Planners[0], arts); rErr != nil {
				addTreeProofItem(report, "child_rollup", swarmID, "", rErr.Error(), false)
			} else if expectedRollup.ChildStatus != snap.Status {
				addTreeProofItem(report, "child_rollup", swarmID, "", fmt.Sprintf("rollup child_status %q does not match swarm status %q", expectedRollup.ChildStatus, snap.Status), false)
			} else if covErr := verifyRollupGoalPlanCoverage(plan, expectedRollup); covErr != nil {
				addTreeProofItem(report, "child_rollup_coverage", swarmID, "", covErr.Error(), false)
			} else {
				verifiedRollupPubs = pubs
				addTreeProofItem(report, "child_rollup", swarmID, expectedRollup.DescendantWorkersDigest, "", false)
			}
		}

		if crossErr := checkCrossTreeDisjointnessWithPubs(snap, expectedRollup, verifiedRollupPubs, vctx.ancestorWitPubs, vctx.ancestorWitConvs); crossErr != nil {
			report.CrossTreeIndependent = false
			addTreeProofItem(report, "cross_tree_independence", swarmID, "", crossErr.Error(), false)
		}
	}

	for _, tn := range snap.TaskOrder {
		t := snap.Tasks[tn]
		if t == nil || len(t.ChildSwarmIDs) == 0 {
			continue
		}
		if t.Result == nil {
			addTreeProofItem(report, "child_parent_task", t.Name, "", "parent task with child swarms is not finalized", false)
			continue
		}
		ho, ok, hErr := exportTaskHandoffV3(vault, stores, taskResultProtocolID(t), t.Result.Head)
		if !ok || hErr != nil {
			report.AllVerified = false
			continue
		}
		manifest, termArts := extractManifestFromHandoffV3(ho)
		witPubs, witConvs := collectTaskWitnessPrincipals(snap, t, ho)
		childCtx := vctx.cloneWithWitnesses(witPubs, witConvs)

		for _, childID := range t.ChildSwarmIDs {
			rollup, rollupDigest, remoteArchiveDigest, pinErr := verifyParentTaskChildRollupPin(snap.SwarmID, t, childID, manifest, termArts, t.ReportAttestation, arts, len(t.ChildSwarmIDs) == 1)
			if pinErr != nil {
				addTreeProofItem(report, "child_rollup_pin", childID, "", pinErr.Error(), false)
				continue
			}
			var childRep *SwarmProofReport
			if _, localErr := m.getLiveShallow(childID); localErr == nil {
				if childRep, err = m.verifyLocalSwarmTreeNode(childID, &ho, rollup, childCtx); err != nil {
					return nil, err
				}
			} else {
				childRep = verifyRemoteChildProofArchiveOffline(childID, &ho, rollup, rollupDigest, remoteArchiveDigest, arts, nil, childCtx)
			}
			appendChildTreeReport(report, childRep)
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
	wantSlot, wantArchSlot := "child_rollup:"+childID, "remote_proof_archive:"+childID
	var outNames, outDigests, termDigests []string
	if manifest != nil {
		outNames, outDigests = make([]string, len(manifest.Outputs)), make([]string, len(manifest.Outputs))
		for i, out := range manifest.Outputs {
			outNames[i], outDigests[i] = out.Name, out.Ref.Digest
		}
	}
	for _, a := range termArts {
		termDigests = append(termDigests, a.Digest)
	}
	attMeta := ""
	if workAtt != nil {
		attMeta = workAtt.MetadataHash
	}
	pin, pErr := governance.TryAppEvalParentChildRollupPin(
		manifest != nil, wantSlot, wantArchSlot, outNames, outDigests, termDigests,
		singleChild, workAtt != nil, attMeta,
	)
	if pErr != nil {
		return nil, "", "", pErr
	}
	switch pin.ErrCode {
	case 1:
		return nil, "", "", fmt.Errorf("parent task %q missing Terminal.Manifest for child %s", t.Name, childID)
	case 2:
		return nil, "", "", fmt.Errorf("parent task %q Manifest.Outputs missing %q", t.Name, wantSlot)
	case 3:
		return nil, "", "", fmt.Errorf("parent task %q Terminal.Artifacts missing child rollup digest %s", t.Name, pin.RollupDigest)
	case 4:
		return nil, "", "", fmt.Errorf("parent task %q ExecutionAttestation.MetadataHash (%s) != child rollup SHA-256 (%s)", t.Name, attMeta, pin.RollupDigest)
	case 5:
		return nil, "", "", fmt.Errorf("parent task %q missing ExecutionAttestation.MetadataHash for child rollups", t.Name)
	case 10:
		return nil, "", "", fmt.Errorf("parent task %q child rollup metadata exceeds verification cap", t.Name)
	}
	rollupDigest, remoteArchiveDigest = pin.RollupDigest, pin.RemoteArchiveDigest

	raw, err := parentArts.GetByDigest(rollupDigest)
	if err != nil {
		return nil, "", "", fmt.Errorf("load/verify child rollup artifact %s: %w", rollupDigest, err)
	}
	parsed, err := parseAndMatchChildRollup(raw, childID, parentSwarmID, t.TaskID)
	if err != nil {
		return nil, "", "", fmt.Errorf("parse child rollup %s: %w", rollupDigest, err)
	}
	return parsed, rollupDigest, remoteArchiveDigest, nil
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

func verifyRemoteChildProofArchiveOffline(childID string, parentHandoff *nex.TaskHandoffV3, expectedRollup *ChildSwarmProofRollup, rollupDigest, remoteArchiveDigest string, parentArts *ArtifactStore, inlineArchive *RemoteChildProofArchive, vctx *treeVerifyContext) *SwarmProofReport {
	rep := &SwarmProofReport{SwarmID: childID, AllVerified: true, DelegationVerified: true, CrossTreeIndependent: true, VerifiedAtUTC: time.Now().UTC()}
	fail := func(kind, name, msg string) *SwarmProofReport {
		addTreeProofItem(rep, kind, name, "", msg, true)
		return rep
	}

	if vctx.visited[childID] {
		return fail("cycle", childID, "cycle detected in remote child archive")
	}
	vctx.visited[childID] = true
	arch := inlineArchive
	if arch == nil {
		if remoteArchiveDigest == "" {
			return fail("remote_proof_archive", childID, "missing RemoteProofBundleSHA256 for non-local child swarm")
		}
		gzBytes, err := parentArts.GetByDigest(remoteArchiveDigest)
		if err != nil {
			return fail("remote_proof_archive", childID, fmt.Sprintf("load/verify RemoteChildProofArchive %s: %v", remoteArchiveDigest, err))
		}
		if arch, err = decodeRemoteChildProofArchive(gzBytes); err != nil {
			return fail("remote_proof_archive", childID, err.Error())
		}
	}
	if arch.ChildSwarmID != childID || arch.DelegationGrant == nil || arch.GoalPlan == nil || arch.Rollup == nil {
		return fail("remote_proof_archive", childID, "incomplete RemoteChildProofArchive (missing grant, goal_plan, or rollup)")
	}
	rep.GoalID, rep.PlanHead = arch.Rollup.ChildGoalID, arch.Rollup.ChildPlanHead
	archRollupH, expRollupH := nex.Hash(*arch.Rollup), ""
	if expectedRollup != nil {
		expRollupH = nex.Hash(*expectedRollup)
	}
	handoffByTaskID := make(map[string]nex.TaskHandoffV3, len(arch.TaskHandoffs))
	hoIDs, hoHashes := make([]string, 0, len(arch.TaskHandoffs)), make([]string, 0, len(arch.TaskHandoffs))
	for _, ho := range arch.TaskHandoffs {
		tid, rHash := ho.Task.ID(), nex.Hash(ho.Result)
		if _, _, err := nex.VerifyTaskHandoffV3(ho, nex.TaskHandoffV3Pins{ExpectedTaskID: tid, ExpectedResultHash: rHash, ExpectedGoalID: arch.Rollup.ChildGoalID, SoDContext: nex.TrustedSoDContextV3{RequireCausalSoD: ho.Claim.RequireCausalSoD}}); err != nil {
			fail("task_handoff", tid, err.Error())
			continue
		}
		handoffByTaskID[tid] = ho
		hoIDs, hoHashes = append(hoIDs, tid), append(hoHashes, rHash)
		rep.Items, rep.TotalChecked = append(rep.Items, ProofVerificationItem{Kind: "task_handoff", Name: ho.Task.Nonce, ID: tid, Head: ho.Result.Head, Outcome: string(ho.Result.Outcome), Verified: true}), rep.TotalChecked+1
	}
	bundleIDs, bundleHeads := make([]string, 0, len(arch.AccordBundles)), make([]string, 0, len(arch.AccordBundles))
	for _, ab := range arch.AccordBundles {
		res, err := nex.VerifyV3AccordBundle(ab, "", "", nex.TrustedSoDContextV3{})
		if err != nil {
			fail("accord_bundle", "accord", err.Error())
			continue
		}
		bundleIDs, bundleHeads = append(bundleIDs, res.AccordID), append(bundleHeads, res.Head)
		rep.Items, rep.TotalChecked = append(rep.Items, ProofVerificationItem{Kind: "accord_bundle", Name: res.AccordID, ID: res.AccordID, Head: res.Head, Verified: true}), rep.TotalChecked+1
	}
	leafIDs, leafHashes := make([]string, len(arch.Rollup.DirectLeafHandoffs)), make([]string, len(arch.Rollup.DirectLeafHandoffs))
	for i, lf := range arch.Rollup.DirectLeafHandoffs {
		leafIDs[i], leafHashes[i] = lf.TaskID, lf.ResultHash
	}
	arIDs, arHeads := make([]string, len(arch.Rollup.AccordBundles)), make([]string, len(arch.Rollup.AccordBundles))
	for i, ar := range arch.Rollup.AccordBundles {
		arIDs[i], arHeads[i] = ar.AccordID, ar.Head
	}
	xchk, xErr := governance.TryAppVerifyRemoteArchiveCrossChecks(expectedRollup != nil, expRollupH, archRollupH, leafIDs, leafHashes, hoIDs, hoHashes, arIDs, arHeads, bundleIDs, bundleHeads)
	if xErr != nil || xchk.ErrCode != 0 {
		return fail("remote_rollup", childID, fmt.Sprintf("cross-check failed: err=%v code=%d", xErr, xchk.ErrCode))
	}
	if xchk.RollupMismatch {
		return fail("remote_rollup", childID, "RemoteChildProofArchive rollup does not match parent-pinned rollup")
	}
	for _, idx := range xchk.BadLeafIndices {
		lf := arch.Rollup.DirectLeafHandoffs[idx]
		fail("task_handoff", lf.TaskName, fmt.Sprintf("missing or mismatched exported TaskHandoffV3 for %s", lf.TaskID))
	}
	for _, idx := range xchk.BadAccordIndices {
		ar := arch.Rollup.AccordBundles[idx]
		fail("accord_bundle", ar.GateID, fmt.Sprintf("missing or head-mismatched exported V3AccordExportBundle for %s", ar.AccordID))
	}
	grant := arch.DelegationGrant
	grantHash := DelegationGrantHash(*grant)
	if err := verifyGrantChain(arch.GrantChain, grant, vctx.rootAuthorityPub, time.Time{}); err != nil {
		rep.DelegationVerified = false
		return fail("delegation_grant", childID, err.Error())
	}
	if err := nex.VerifyGoalPlan(*arch.GoalPlan, arch.Rollup.ChildGoalID, arch.Rollup.ChildPlanHead); err != nil {
		return fail("goal_plan", childID, fmt.Sprintf("remote VerifyGoalPlan failed: %v", err))
	}
	var parentAuthMatch, delegateMatch bool
	if parentHandoff != nil {
		parentAuthMatch, delegateMatch = grant.ParentAuthority == parentHandoff.Task.Authority.ID(), grant.DelegatePubID == parentHandoff.Claim.WorkerID
	}
	deleg, dlErr := governance.TryAppEvalRemoteDelegationChecks(
		true, true, true, true, parentHandoff != nil, parentAuthMatch, delegateMatch,
		arch.GoalPlan.Spec.ConstraintsHash == grantHash, int64(len(arch.GoalPlan.Spec.Planners)), len(arch.GoalPlan.Spec.Planners) == 1 && arch.GoalPlan.Spec.Planners[0].ID() == grant.DelegatePubID,
	)
	if dlErr != nil {
		rep.DelegationVerified = false
		return fail("delegation_grant", childID, dlErr.Error())
	}
	rep.DelegationVerified = deleg.DelegationVerified
	switch deleg.ErrCode {
	case 2:
		return fail("delegation_grant", childID, fmt.Sprintf("grant parent_authority %s != parent authority %s", grant.ParentAuthority, parentHandoff.Task.Authority.ID()))
	case 3:
		return fail("delegation_grant", childID, fmt.Sprintf("grant delegate_pub_id %s != parent Claim.WorkerID %s", grant.DelegatePubID, parentHandoff.Claim.WorkerID))
	case 4:
		return fail("goal_plan", childID, fmt.Sprintf("remote GoalSpec.ConstraintsHash %s != DelegationGrantHash %s", arch.GoalPlan.Spec.ConstraintsHash, grantHash))
	case 5:
		return fail("goal_plan", childID, "remote GoalSpec.Planners must contain solely DelegatePubID")
	}
	rep.GoalPlanVerified, rep.TotalChecked = true, rep.TotalChecked+1
	rep.Items = append(rep.Items, ProofVerificationItem{Kind: "goal_plan", Name: "goal_plan", ID: rep.GoalID, Head: rep.PlanHead, Verified: true})
	if err := verifyChildSwarmProofRollup(arch.Rollup, arch.GoalPlan.Spec.Planners[0]); err != nil {
		return fail("child_rollup", childID, err.Error())
	}
	if err := verifyRollupGoalPlanCoverage(*arch.GoalPlan, arch.Rollup); err != nil {
		return fail("child_rollup_coverage", childID, err.Error())
	}
	if crossErr := checkCrossTreeDisjointness(nil, arch.Rollup, vctx.ancestorWitPubs, vctx.ancestorWitConvs); crossErr != nil {
		rep.CrossTreeIndependent = false
		fail("cross_tree_independence", childID, crossErr.Error())
	}
	for _, sub := range arch.Rollup.DirectChildRollups {
		nestedArch, ok := arch.NestedArchives[sub.ChildSwarmID]
		if !ok {
			fail("nested_remote_archive", sub.ChildSwarmID, "missing nested archive inside RemoteChildProofArchive")
			continue
		}
		var subParentHO *nex.TaskHandoffV3
		var extraWits []string
		if nestedArch.Rollup != nil {
			if ho, found := handoffByTaskID[nestedArch.Rollup.ParentTaskID]; found {
				hoCp := ho
				subParentHO = &hoCp
				for _, st := range hoCp.Spec.Stages {
					extraWits = append(extraWits, st.AllowedWitnesses...)
				}
			}
		}
		appendChildTreeReport(rep, verifyRemoteChildProofArchiveOffline(sub.ChildSwarmID, subParentHO, nestedArch.Rollup, sub.RollupArtifactSHA256, "", parentArts, &nestedArch, vctx.cloneWithWitnesses(extraWits, nil)))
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
		sum, lin, budget, tracker = lv.Summary, cloneSwarmLineagePtr(lv.Lineage), cloneTreeBudgetPtr(lv.Budget), ls.treeTracker
		if lv.Lineage != nil {
			childIDs = slices.Clone(lv.Lineage.ChildSwarmIDs)
		}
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
		sum, lin, budget, tracker = ls.aggregate.Summary(ls.depth), cloneSwarmLineage(st.Lineage), cloneTreeBudget(st.Budget), ls.treeTracker
		ls.mu.RUnlock()
	}
	var budgetPct float64
	if tracker != nil {
		budget, budgetPct = lineage.ProjectTreeNodeBudget(budget, sum.Depth, true, tracker.BudgetSnapshot(), tracker.LiveUsedTokens(m.usageTracker))
	}
	node := &SwarmTreeNode{Summary: sum, Lineage: lin, Budget: budget, BudgetPct: budgetPct}
	for _, cid := range childIDs {
		if childNode, cErr := m.buildSwarmTreeNode(cid, visited); cErr == nil && childNode != nil {
			node.Children = append(node.Children, childNode)
		}
	}
	return node, nil
}

// --- Blueprint §7.5 CausalSoD Fork-Taint & Transitive SubLease Lineage Helpers ---

// CollectSubLeaseDelegatorEdges derives deduplicated Blueprint §7.5 SubLeaseEdge
// records from snap.Lineage (GrantChain delegate hops, ParentLease, and
// ParentCoordinatorID) and active/completed task SubLease links.
// When stageID is empty, emitted edges apply globally across all stages in a
// nex.CausalSoDGraph; when non-empty, edges are scoped to stageID.
func CollectSubLeaseDelegatorEdges(snap *SwarmSnapshot, stageID string) []nex.SubLeaseEdge {
	return lineage.CollectSubLeaseDelegatorEdges(snap, stageID)
}

func upsertLineageActor(actorByID map[string]nex.ActorIdentity, actorOrder *[]string, pubsByID map[string]nex.Public, id string, pub nex.Public, hasPub bool, fam, conv, forkSrc, forkRoot string, isCoord bool) {
	var pubKey ed25519.PublicKey
	if hasPub && len(pub.Signing) == ed25519.PublicKeySize {
		pubKey = slices.Clone(pub.Signing)
		if _, ok := pubsByID[id]; !ok || len(pub.Encryption) > 0 {
			pubsByID[id] = nex.Public{Signing: slices.Clone(pub.Signing), Encryption: slices.Clone(pub.Encryption)}
		}
	}
	if prev, exists := actorByID[id]; exists {
		if len(prev.PubKey) == 0 && len(pubKey) == ed25519.PublicKeySize {
			prev.PubKey = pubKey
		}
		prev.ModelFamily, prev.ConvID = nonEmpty(prev.ModelFamily, fam), nonEmpty(prev.ConvID, conv)
		prev.ForkSourceConvID, prev.ForkRootConvID, prev.IsCoordinator = nonEmpty(prev.ForkSourceConvID, forkSrc), nonEmpty(prev.ForkRootConvID, forkRoot), prev.IsCoordinator || isCoord
		actorByID[id] = prev
		return
	}
	*actorOrder = append(*actorOrder, id)
	actorByID[id] = nex.ActorIdentity{ID: id, PubKey: pubKey, ModelFamily: fam, ConvID: conv, ForkSourceConvID: forkSrc, ForkRootConvID: forkRoot, IsCoordinator: isCoord}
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
	var vaults, poolVaults []*KeyVault
	visited := make(map[string]bool)
	for curID := strings.TrimSpace(swarmID); curID != ""; {
		if visited[curID] {
			return nil, nil, nil, fmt.Errorf("cycle in swarm lineage at %q", curID)
		}
		visited[curID] = true
		ls, snap, v, pv, _, err := m.loadHydratedSnap(curID)
		if err != nil {
			if ls == nil {
				break
			}
			return nil, nil, nil, err
		}
		chain, vaults, poolVaults = append(chain, snap), append(vaults, v), append(poolVaults, pv)
		curID = ""
		if snap.Lineage != nil {
			curID = strings.TrimSpace(snap.Lineage.ParentSwarmID)
		}
	}
	if len(chain) == 0 {
		return nil, nil, nil, fmt.Errorf("swarm %q not found", swarmID)
	}

	actorByID, actorOrder, pubsByID := make(map[string]nex.ActorIdentity), make([]string, 0, 16), make(map[string]nex.Public)
	var allEdges []nex.SubLeaseEdge
	var seenEdgeKeys []string

	for i := len(chain) - 1; i >= 0; i-- {
		snap, v, pv := chain[i], vaults[i], poolVaults[i]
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
			actorID := strings.TrimSpace(mem.PublicID)
			var pub nex.Public
			var hasPub bool
			if mem.Name != "" {
				if pub, hasPub = vaultPublicKey(mv, mem.Name); hasPub {
					if actorID != "" && actorID != pub.ID() {
						return nil, nil, nil, fmt.Errorf("member @%s public_id %q does not match vaulted Ed25519 key %q", mem.Name, actorID, pub.ID())
					}
					actorID = pub.ID()
				}
			}
			if actorID == "" {
				continue
			}
			fam := normalizedMemberModelFamily(mem.ModelFamily, mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
			if fam == "other" && strings.TrimSpace(mem.ModelFamily) == "" && mem.ModelLabel == "" && mem.ModelEnum == "" && mem.ModelRequested == "" {
				fam = ""
			}
			upsertLineageActor(actorByID, &actorOrder, pubsByID, actorID, pub, hasPub, fam, strings.TrimSpace(mem.ConversationID), strings.TrimSpace(mem.ForkSourceConvID), strings.TrimSpace(mem.ForkRootConvID), isRoot && mem.Role == RoleCoordinator)
		}
		if v != nil {
			if dPub, ok, dErr := v.PublicKey(subleaseDeciderVaultKey); dErr == nil && ok && len(dPub.Signing) == ed25519.PublicKeySize && dPub.Validate() == nil {
				if dID := dPub.ID(); dID != "" {
					upsertLineageActor(actorByID, &actorOrder, pubsByID, dID, dPub, true, "", "", "", "", false)
				}
			}
		}
		if rawEdges := CollectSubLeaseDelegatorEdges(snap, stageID); len(rawEdges) > 0 {
			keys := make([]string, len(rawEdges))
			for idx, e := range rawEdges {
				keys[idx] = e.ChildActorID + "|" + e.DelegatorActorID + "|" + e.StageID
			}
			dd, dErr := governance.TryAppFilterDedupStrings(keys, seenEdgeKeys)
			if dErr != nil || dd.ErrCode != 0 {
				return nil, nil, nil, fmt.Errorf("dedup sublease edges: err=%v code=%d", dErr, dd.ErrCode)
			}
			for _, keepIdx := range dd.KeepIndices {
				seenEdgeKeys, allEdges = append(seenEdgeKeys, keys[keepIdx]), append(allEdges, rawEdges[keepIdx])
			}
		}
	}
	actors := make([]nex.ActorIdentity, len(actorOrder))
	for i, id := range actorOrder {
		actors[i] = actorByID[id]
	}
	return actors, pubsByID, allEdges, nil
}
