package swarm

import (
	"encoding/json"
	"fmt"
	"runtime"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

// taskResultProtocolID returns the protocol ID that produced t.Result, which
// differs from t.ProtocolID once a rejected task has been re-claimed for gen+1.
func taskResultProtocolID(t *TaskRecord) string {
	if t != nil && t.Result != nil && t.Result.Lease.ProtocolID != "" {
		return t.Result.Lease.ProtocolID
	}
	if t == nil {
		return ""
	}
	return t.ProtocolID
}

// VerifySwarmProofs replays every finalized TaskHandoffV3 (+ artifact SHA-256 bytes)
// and every terminal V3AccordExportBundle completely offline using zero private keys.
// Uses ref-counted acquireSwarmStores so terminal child DBs lazily reopen and
// release cleanly on return.
func (m *Manager) VerifySwarmProofs(swarmID string, includeRawJSON bool) (*SwarmProofReport, error) {
	return m.verifySwarmProofs(swarmID, includeRawJSON, nil)
}

func (m *Manager) verifySwarmProofs(swarmID string, includeRawJSON bool, verifiedPlan *nex.GoalPlan) (*SwarmProofReport, error) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	if err := m.ensureVaultAndArtifacts(ls); err != nil {
		return nil, err
	}
	stores, _, releaseStores, err := ls.residency.Acquire()
	if err != nil {
		return nil, fmt.Errorf("acquire swarm stores for VerifySwarmProofs(%s): %w", swarmID, err)
	}
	defer releaseStores()
	verifyStart := time.Now()
	defer func() {
		telemetry.Default().Nexum.ObserveVerifySwarmProofs(time.Since(verifyStart))
	}()

	// Snapshot immutable verification metadata under lock, then run CPU-heavy offline
	// Ed25519 / SHA-256 / Paillier GMR proof verification completely lock-free.
	ls.mu.Lock()
	snap := ls.snapshotLocked()
	vault := ls.vault
	arts := ls.artifacts
	vaultTrusted := ls.trustedLifecycleAuthoritiesLocked()
	ls.mu.Unlock()

	report := &SwarmProofReport{
		SwarmID:       snap.SwarmID,
		GoalID:        snap.NexumGoalID,
		PlanHead:      snap.NexumPlanHead,
		AllVerified:   true,
		VerifiedAtUTC: time.Now().UTC(),
	}

	var finalizedTasks []*TaskRecord
	for _, tn := range snap.TaskOrder {
		if t := snap.Tasks[tn]; t != nil && t.Result != nil {
			finalizedTasks = append(finalizedTasks, t)
		}
	}
	taskItems := make([]ProofVerificationItem, len(finalizedTasks))
	if len(finalizedTasks) > 0 {
		// Step 1: Export raw TaskHandoffV3s (skipping serial per-item re-verification).
		type exportedEntry struct {
			idx     int
			task    *TaskRecord
			handoff nex.TaskHandoffV3
		}
		var exported []exportedEntry
		var handoffs []nex.TaskHandoffV3
		var pins []nex.TaskHandoffV3Pins
		var resultHashes []string
		for idx, t := range finalizedTasks {
			item := ProofVerificationItem{
				Kind:    "task_handoff",
				Name:    t.Name,
				ID:      t.TaskID,
				Head:    t.Result.Head,
				Outcome: string(t.Result.Outcome),
			}
			claimV3, ok := vault.ClaimV3(taskResultProtocolID(t))
			if !ok {
				item.Error = "missing V3 claim proof in vault"
				taskItems[idx] = item
				continue
			}
			ho, err := stores.Coordination.ExportHandoffV3(claimV3, t.Result.Head, nex.TrustedSoDContextV3{RequireCausalSoD: claimV3.RequireCausalSoD})
			if err != nil {
				item.Error = err.Error()
				taskItems[idx] = item
				continue
			}
			rHash := nex.Hash(*t.Result)
			taskItems[idx] = item
			exported = append(exported, exportedEntry{idx: idx, task: t, handoff: ho})
			handoffs = append(handoffs, ho)
			pins = append(pins, nex.TaskHandoffV3Pins{
				ExpectedTaskID:     t.TaskID,
				ExpectedResultHash: rHash,
				ExpectedGoalID:     snap.NexumGoalID,
				ExpectedAuthority:  claimV3.AuthorityID,
				ExpectedSpecDigest: claimV3.SpecDigest,
				MinGeneration:      t.Result.Lease.Generation,
				SoDContext:         nex.TrustedSoDContextV3{RequireCausalSoD: claimV3.RequireCausalSoD},
			})
			resultHashes = append(resultHashes, rHash)
		}

		// Step 2: Cache-aware multi-core parallel offline Ed25519 + SHA-256 verification.
		if len(handoffs) > 0 {
			proofCache := DefaultProofCache()
			workers := runtime.GOMAXPROCS(0)
			batchResults, batchErrs := VerifyTaskHandoffsV3PerItemCached(proofCache, handoffs, pins, workers)

			uniqueDigestsMap := make(map[string]struct{})
			var uniqueDigests []string
			for j := range exported {
				if batchErrs[j] != nil {
					continue
				}
				for _, art := range batchResults[j].Artifacts {
					if _, seen := uniqueDigestsMap[art.Digest]; !seen {
						uniqueDigestsMap[art.Digest] = struct{}{}
						uniqueDigests = append(uniqueDigests, art.Digest)
					}
				}
			}
			artErrByDigest := make(map[string]error, len(uniqueDigests))
			if len(uniqueDigests) > 0 {
				artErrs := make([]error, len(uniqueDigests))
				runParallelRange(len(uniqueDigests), workers, func(i int) {
					artErrs[i] = VerifyArtifactStoreCached(proofCache, arts, uniqueDigests[i])
				})
				for i, d := range uniqueDigests {
					artErrByDigest[d] = artErrs[i]
				}
			}

			for j, exp := range exported {
				item := taskItems[exp.idx]
				if batchErrs[j] != nil {
					item.Error = batchErrs[j].Error()
					taskItems[exp.idx] = item
					continue
				}
				res := batchResults[j]
				artOK := true
				for _, art := range res.Artifacts {
					if err := artErrByDigest[art.Digest]; err != nil {
						artOK = false
						item.Error = fmt.Sprintf("artifact %s (%s) failed verification: %v", art.Slot, art.Digest, err)
						break
					}
					item.Artifacts++
				}
				if exp.task != nil && exp.task.ReportAttestation != nil {
					if item.Attestations == nil {
						item.Attestations = make(map[string]*nex.ExecutionAttestation)
					}
					attCopy := *exp.task.ReportAttestation
					item.Attestations["worker"] = &attCopy
				}
				for _, st := range exp.handoff.Transcript.Stages {
					for _, rv := range st.Reviews {
						if rv.ModelFamily != "" {
							if item.Attestations == nil {
								item.Attestations = make(map[string]*nex.ExecutionAttestation)
							}
							item.Attestations["witness:"+rv.ReviewerID] = &nex.ExecutionAttestation{ProviderFamily: rv.ModelFamily}
						}
					}
				}
				item.Verified = artOK
				if artOK {
					indexOutcomeHandoff(snap.SwarmID, exp.handoff, resultHashes[j], true)
				}
				if includeRawJSON {
					if raw, err := json.Marshal(exp.handoff); err == nil {
						item.ExportJSON = string(raw)
					}
				}
				taskItems[exp.idx] = item
			}
		}
	}
	for i, item := range taskItems {
		if !item.Verified {
			failedOutcomeHandoff(snap.SwarmID, item.ID, finalizedTasks[i].ResultHash)
			report.AllVerified = false
		}
		report.Items = append(report.Items, item)
		report.TotalChecked++
	}

	var terminalAccords []*AccordRecord
	for _, gid := range snap.AccordOrder {
		if ac := snap.Accords[gid]; ac != nil && ac.Phase != nex.AccordPhaseOpen {
			terminalAccords = append(terminalAccords, ac)
		}
	}
	if len(terminalAccords) > 0 {
		proofCache := DefaultProofCache()
		accordItems := make([]ProofVerificationItem, len(terminalAccords))
		runParallelRange(len(terminalAccords), runtime.GOMAXPROCS(0), func(i int) {
			ac := terminalAccords[i]
			item := ProofVerificationItem{
				Kind:    "accord_bundle",
				Name:    ac.GateID,
				ID:      ac.AccordID,
				Head:    ac.Head,
				Outcome: string(ac.Phase),
				Sealed:  IsV3AccordPrivacy(ac.Privacy),
			}
			if ac.Outcome != nil && ac.Outcome.WinningOptionID != "" {
				item.Outcome = fmt.Sprintf("%s:%s", ac.Phase, ac.Outcome.WinningOptionID)
			} else if ac.Phase == nex.AccordPhaseDeadlocked && ac.FallbackWinner != "" {
				item.Outcome = fmt.Sprintf("%s(fallback:%s)", ac.Phase, ac.FallbackWinner)
				item.FallbackWinner = ac.FallbackWinner
				item.FallbackReason = ac.FallbackReason
				item.EngineFallbackNonTally = true
			}
			if IsV3AccordPrivacy(ac.Privacy) {
				if ac.Phase == nex.AccordPhaseExpired {
					item.Verified = true
				} else if bundle, bErr := stores.Accords.ExportBundle(ac.AccordID); bErr == nil {
					if _, vErr := VerifyV3AccordBundleCached(proofCache, bundle, ac.AccordID, ac.Head, nex.TrustedSoDContextV3{}); vErr != nil {
						item.Error = vErr.Error()
					} else {
						item.Verified = true
						if includeRawJSON {
							if raw, mErr := json.Marshal(bundle); mErr == nil {
								item.ExportJSON = string(raw)
							}
						}
					}
				} else if err := m.V3Accords().VerifyAccord(snap.SwarmID, ac.GateID); err != nil {
					item.Error = err.Error()
				} else {
					item.Verified = true
					if includeRawJSON {
						if ac.Privacy == BallotPrivacyThresholdPaillier || ac.ThresholdT > 0 {
							if b, bErr := m.V3Accords().ExportThresholdBundle(snap.SwarmID, ac.GateID); bErr == nil {
								if raw, mErr := json.Marshal(nex.NewV3ThresholdAccordExportBundle(b)); mErr == nil {
									item.ExportJSON = string(raw)
								}
							}
						} else if b, bErr := m.V3Accords().ExportBundle(snap.SwarmID, ac.GateID); bErr == nil {
							if raw, mErr := json.Marshal(nex.NewV3TwoPhaseSealedAccordExportBundle(b)); mErr == nil {
								item.ExportJSON = string(raw)
							}
						}
					}
				}
				accordItems[i] = item
				return
			}
			if bundle, err := stores.Accords.ExportBundle(ac.AccordID); err != nil {
				item.Error = err.Error()
			} else if _, err := VerifyV3AccordBundleCached(proofCache, bundle, ac.AccordID, ac.Head, nex.TrustedSoDContextV3{}); err != nil {
				item.Error = err.Error()
			} else {
				item.Verified = true
				if includeRawJSON {
					if raw, err := json.Marshal(bundle); err == nil {
						item.ExportJSON = string(raw)
					}
				}
			}
			accordItems[i] = item
		})
		for _, item := range accordItems {
			if !item.Verified {
				report.AllVerified = false
			}
			report.Items = append(report.Items, item)
			report.TotalChecked++
		}
	}

	lifecycleItems := verifySwarmLifecycleItems(snap, stores, vaultTrusted, includeRawJSON)
	for _, item := range lifecycleItems {
		if !item.Verified {
			report.AllVerified = false
		}
		report.Items = append(report.Items, item)
		report.TotalChecked++
	}

	planItem := verifySwarmGoalPlan(stores, snap, verifiedPlan)
	if !planItem.Verified {
		report.AllVerified = false
	} else {
		report.GoalPlanVerified = true
	}
	report.Items = append(report.Items, planItem)
	report.TotalChecked++

	return report, nil
}

func verifySwarmGoalPlan(stores *NexumStores, snap *SwarmSnapshot, verifiedPlan *nex.GoalPlan) ProofVerificationItem {
	item := ProofVerificationItem{
		Kind:    "goal_plan",
		Name:    "goal_plan",
		ID:      snap.NexumGoalID,
		Head:    snap.NexumPlanHead,
		Outcome: snap.Status,
	}
	if snap.NexumGoalID == "" || snap.NexumPlanHead == "" {
		item.Error = "missing NexumGoalID or NexumPlanHead in swarm snapshot"
		return item
	}
	plan, err := stores.Goals.View(snap.NexumGoalID)
	if err != nil {
		item.Error = fmt.Sprintf("load GoalPlan %s: %v", snap.NexumGoalID, err)
		return item
	}
	if err := nex.VerifyGoalPlan(plan, snap.NexumGoalID, snap.NexumPlanHead); err != nil {
		item.Error = fmt.Sprintf("VerifyGoalPlan failed: %v", err)
		return item
	}
	coordPubID := ""
	if coordMem := snap.Members[RoleCoordinator]; coordMem != nil {
		coordPubID = coordMem.PublicID
	}
	if coordPubID == "" {
		item.Error = "missing @coordinator PublicID in swarm snapshot"
		return item
	}
	plannerFound := false
	for _, p := range plan.Spec.Planners {
		if p.ID() == coordPubID {
			plannerFound = true
			break
		}
	}
	if !plannerFound {
		item.Error = fmt.Sprintf("@coordinator public ID %s not found in GoalSpec.Planners", coordPubID)
		return item
	}

	planTaskIDs := make(map[string]bool)
	planAccordIDs := make(map[string]bool)
	for _, signedRev := range plan.Revisions {
		for _, ts := range signedRev.Revision.Tasks {
			planTaskIDs[ts.ID()] = true
		}
		for _, gate := range signedRev.Revision.Gates {
			planAccordIDs[gate.AccordID] = true
		}
	}
	for _, tn := range snap.TaskOrder {
		t := snap.Tasks[tn]
		if t == nil {
			continue
		}
		if t.PlanRegistered || t.TaskID != "" || t.Result != nil {
			if t.TaskID == "" || !planTaskIDs[t.TaskID] {
				item.Error = fmt.Sprintf("task %q (%s) not anchored in GoalPlan revisions", t.Name, t.TaskID)
				return item
			}
		}
	}
	for _, gid := range snap.AccordOrder {
		ac := snap.Accords[gid]
		if ac == nil {
			continue
		}
		if ac.AccordID == "" || !planAccordIDs[ac.AccordID] {
			item.Error = fmt.Sprintf("accord %q (%s) not anchored in GoalPlan revisions", ac.GateID, ac.AccordID)
			return item
		}
	}
	if verifiedPlan != nil {
		*verifiedPlan = plan
	}
	item.Verified = true
	return item
}
