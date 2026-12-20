package swarm

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

// ExportProofsRequest selects offline-verifiable cryptographic proofs to export
// from a swarm (and optionally its descendant child swarms).
type ExportProofsRequest struct {
	SwarmID         string   `json:"swarm_id"`
	TaskNames       []string `json:"task_names,omitempty"`
	AccordGateIDs   []string `json:"accord_gate_ids,omitempty"`
	IncludeChildren bool     `json:"include_children,omitempty"`
}

// ExportedTaskHandoff pairs a finalized task's verified TaskHandoffV3 with its metadata.
type ExportedTaskHandoff struct {
	TaskName   string            `json:"task_name"`
	TaskID     string            `json:"task_id"`
	ProtocolID string            `json:"protocol_id"`
	Head       string            `json:"head"`
	ResultHash string            `json:"result_hash"`
	Outcome    nex.TaskOutcome   `json:"outcome"`
	Verified   bool              `json:"verified"`
	Error      string            `json:"error,omitempty"`
	Handoff    nex.TaskHandoffV3 `json:"handoff"`
}

// ExportedAccordBundle pairs an Accord's exported V3AccordExportBundle with offline
// VerifyV3AccordBundle verification status and evaluated OptionGuardStatuses.
type ExportedAccordBundle struct {
	GateID                 string                   `json:"gate_id"`
	AccordID               string                   `json:"accord_id"`
	Phase                  nex.AccordPhase          `json:"phase"`
	Head                   string                   `json:"head"`
	Sealed                 bool                     `json:"sealed,omitempty"`
	Verified               bool                     `json:"verified"`
	FallbackWinner         string                   `json:"fallback_winner,omitempty"`
	FallbackReason         string                   `json:"fallback_reason,omitempty"`
	EngineFallbackNonTally bool                     `json:"engine_fallback_non_tally,omitempty"`
	Error                  string                   `json:"error,omitempty"`
	GuardStatuses          []nex.OptionGuardStatus  `json:"guard_statuses,omitempty"`
	Bundle                 nex.V3AccordExportBundle `json:"bundle"`
}

// ExportedEvidenceProtocolBundle pairs a ProtocolV3EvidenceBundle attested on an Accord
// (or created via Accord actuation) with offline VerifyProtocolV3EvidenceBundle status.
type ExportedEvidenceProtocolBundle struct {
	GateID     string                       `json:"gate_id,omitempty"`
	EvidenceID string                       `json:"evidence_id,omitempty"`
	ProtocolID string                       `json:"protocol_id"`
	Head       string                       `json:"head"`
	Phase      string                       `json:"phase"`
	Verified   bool                         `json:"verified"`
	Error      string                       `json:"error,omitempty"`
	Bundle     nex.ProtocolV3EvidenceBundle `json:"bundle"`
}

// ExportedChildRollup pairs a descendant child swarm's signed ChildSwarmProofRollup
// (and optional nested ProofExportBundle) with verification status.
type ExportedChildRollup struct {
	ChildSwarmID   string                 `json:"child_swarm_id"`
	ParentTaskName string                 `json:"parent_task_name,omitempty"`
	RollupSHA256   string                 `json:"rollup_sha256,omitempty"`
	Verified       bool                   `json:"verified"`
	Error          string                 `json:"error,omitempty"`
	Rollup         *ChildSwarmProofRollup `json:"rollup,omitempty"`
	ChildProofs    *ProofExportBundle     `json:"child_proofs,omitempty"`
}

// ProofExportBundle is the complete offline-verifiable proof export returned by
// ExportSwarmProofs and the read-only nex_proof_export MCP tool.
type ProofExportBundle struct {
	SwarmID                 string                           `json:"swarm_id"`
	GoalID                  string                           `json:"goal_id"`
	PlanHead                string                           `json:"plan_head"`
	ExportedAtUTC           time.Time                        `json:"exported_at_utc"`
	AllVerified             bool                             `json:"all_verified"`
	TaskHandoffs            []ExportedTaskHandoff            `json:"task_handoffs,omitempty"`
	AccordBundles           []ExportedAccordBundle           `json:"accord_bundles,omitempty"`
	EvidenceProtocolBundles []ExportedEvidenceProtocolBundle `json:"evidence_protocol_bundles,omitempty"`
	LifecycleReceipts       []TaskLifecycleReceipt           `json:"lifecycle_receipts,omitempty"`
	// ClaimedLifecycleAuthorities is informational metadata exported alongside receipts.
	// It is NEVER trusted automatically during offline verification; callers MUST supply
	// an external trust anchor map to VerifyExportedLifecycleReceipts.
	ClaimedLifecycleAuthorities map[string]nex.Public `json:"claimed_lifecycle_authorities,omitempty"`
	ChildRollups                []ExportedChildRollup `json:"child_rollups,omitempty"`
}

func resolveSwarmTrustedLifecycleAuthorities(stores *NexumStores, snap *SwarmSnapshot, vaultTrusted map[string]nex.Public) (map[string]nex.Public, error) {
	trusted := make(map[string]nex.Public)
	if snap == nil {
		return trusted, nil
	}
	if stores != nil && stores.Goals != nil && snap.NexumGoalID != "" {
		plan, err := stores.Goals.View(snap.NexumGoalID)
		if err != nil {
			return nil, fmt.Errorf("load GoalPlan %s: %w", snap.NexumGoalID, err)
		}
		if err := nex.VerifyGoalPlan(plan, snap.NexumGoalID, snap.NexumPlanHead); err != nil {
			return nil, fmt.Errorf("VerifyGoalPlan failed: %w", err)
		}
		for id, pub := range CollectTrustedLifecycleAuthorities(snap, plan.Spec.Planners...) {
			trusted[id] = pub
		}
		// Add verified RolePlanner keys whose PublicID matches snap.Members (coordinator
		// key must still remain anchored via GoalSpec.Planners above).
		for _, mem := range snap.Members {
			if mem == nil || mem.Role != RolePlanner || strings.TrimSpace(mem.PublicID) == "" {
				continue
			}
			if pub, ok := vaultTrusted[strings.TrimSpace(mem.PublicID)]; ok {
				if err := pub.Validate(); err == nil && pub.ID() == mem.PublicID {
					trusted[pub.ID()] = pub
				}
			}
		}
		return trusted, nil
	}
	var fallback []nex.Public
	for _, pub := range vaultTrusted {
		fallback = append(fallback, pub)
	}
	return CollectTrustedLifecycleAuthorities(snap, fallback...), nil
}

func verifySwarmTaskLifecycleReceipt(t *TaskRecord, swarmID string, r *TaskLifecycleReceipt, trusted map[string]nex.Public) error {
	if err := VerifyTaskLifecycleReceipt(r, trusted); err != nil {
		return err
	}
	if swarmID != "" && r.SwarmID != swarmID {
		return fmt.Errorf("lifecycle receipt swarm_id %q does not match swarm %q", r.SwarmID, swarmID)
	}
	if t != nil {
		if r.TaskName != t.Name {
			return fmt.Errorf("lifecycle receipt task_name %q does not match task %q", r.TaskName, t.Name)
		}
		if t.TaskID != "" && r.TaskID != "" && r.TaskID != t.TaskID {
			return fmt.Errorf("lifecycle receipt task_id %q does not match task %q task_id %q", r.TaskID, t.Name, t.TaskID)
		}
		if IsTaskOmittedFromActiveTotal(t.Status) && r.ToStatus != t.Status {
			return fmt.Errorf("lifecycle receipt to_status %q does not match task %q status %q", r.ToStatus, t.Name, t.Status)
		}
	}
	return nil
}

func verifySwarmLifecycleItems(snap *SwarmSnapshot, stores *NexumStores, vaultTrusted map[string]nex.Public, includeRawJSON bool) []ProofVerificationItem {
	tasks := orderedTasksFromSnapshot(snap)
	if len(tasks) == 0 {
		return nil
	}
	var candidates []*TaskRecord
	for _, t := range tasks {
		if t != nil && (t.LifecycleReceipt != nil || IsTaskOmittedFromActiveTotal(t.Status)) {
			candidates = append(candidates, t)
		}
	}
	if len(candidates) == 0 {
		return nil
	}
	trusted, authErr := resolveSwarmTrustedLifecycleAuthorities(stores, snap, vaultTrusted)
	items := make([]ProofVerificationItem, 0, len(candidates))
	for _, t := range candidates {
		item := ProofVerificationItem{
			Kind:    "task_lifecycle",
			Name:    t.Name,
			ID:      nonEmpty(t.TaskID, snap.SwarmID+":"+t.Name),
			Outcome: t.Status,
		}
		if t.LifecycleReceipt == nil {
			item.Error = fmt.Sprintf("task %q in terminal status %q is missing signed TaskLifecycleReceipt", t.Name, t.Status)
			items = append(items, item)
			continue
		}
		r := *cloneTaskLifecycleReceiptPtr(t.LifecycleReceipt)
		item.ID = nonEmpty(r.TaskID, item.ID)
		item.Head = nex.Hash(r)
		item.Outcome = nonEmpty(r.ToStatus, t.Status)
		if includeRawJSON {
			if raw, err := json.Marshal(r); err == nil {
				item.ExportJSON = string(raw)
			}
		}
		if authErr != nil {
			item.Error = fmt.Sprintf("trusted lifecycle authorities unavailable: %v", authErr)
			items = append(items, item)
			continue
		}
		if err := verifySwarmTaskLifecycleReceipt(t, snap.SwarmID, &r, trusted); err != nil {
			item.Error = err.Error()
			items = append(items, item)
			continue
		}
		item.Verified = true
		items = append(items, item)
	}
	return items
}

// VerifyExportedLifecycleReceipts performs completely offline Ed25519 verification
// across every TaskLifecycleReceipt in an exported ProofExportBundle using strictly the
// caller-supplied external trust anchor map (never bundle.ClaimedLifecycleAuthorities).
// Empty or nil trusted maps fail closed.
func VerifyExportedLifecycleReceipts(bundle *ProofExportBundle, trusted map[string]nex.Public) error {
	if bundle == nil {
		return errors.New("proof export bundle is nil")
	}
	if len(trusted) == 0 {
		return errors.New("offline lifecycle receipt verification requires explicit non-empty trusted authority key map")
	}
	if len(bundle.LifecycleReceipts) == 0 {
		return nil
	}
	var errs []error
	for i := range bundle.LifecycleReceipts {
		r := bundle.LifecycleReceipts[i]
		if err := VerifyTaskLifecycleReceipt(&r, trusted); err != nil {
			errs = append(errs, fmt.Errorf("lifecycle_receipts[%d] (%s): %w", i, r.TaskName, err))
			continue
		}
		if bundle.SwarmID != "" && r.SwarmID != bundle.SwarmID {
			errs = append(errs, fmt.Errorf("lifecycle_receipts[%d] (%s): swarm_id %q does not match bundle %q", i, r.TaskName, r.SwarmID, bundle.SwarmID))
		}
	}
	return errors.Join(errs...)
}

type proofExportVisited struct {
	mu      sync.Mutex
	visited map[string]bool
}

func (v *proofExportVisited) claim(swarmID string) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.visited[swarmID] {
		return false
	}
	v.visited[swarmID] = true
	return true
}

func runParallelRange(n, workers int, fn func(i int)) {
	if n <= 0 {
		return
	}
	if n == 1 || workers == 1 {
		for i := range n {
			fn(i)
		}
		return
	}
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	par := min(workers, n)
	var wg sync.WaitGroup
	jobs := make(chan int, n)
	for i := range n {
		jobs <- i
	}
	close(jobs)
	for range par {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				fn(idx)
			}
		}()
	}
	wg.Wait()
}

// ExportSwarmProofs performs a strictly read-only export and parallel offline
// cryptographic verification (backed by VerifiedProofCache) of TaskHandoffV3s,
// V3AccordExportBundles, ProtocolV3EvidenceBundles, and optional descendant ChildSwarmProofRollups.
func (m *Manager) ExportSwarmProofs(req ExportProofsRequest) (*ProofExportBundle, error) {
	return m.exportSwarmProofsRecursive(req, &proofExportVisited{visited: make(map[string]bool)})
}

func (m *Manager) exportSwarmProofsRecursive(req ExportProofsRequest, visited *proofExportVisited) (*ProofExportBundle, error) {
	swarmID := strings.TrimSpace(req.SwarmID)
	if swarmID == "" {
		return nil, errors.New("swarm_id is required")
	}
	if !visited.claim(swarmID) {
		return nil, nil
	}

	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	if err := m.ensureVaultAndArtifacts(ls); err != nil {
		return nil, err
	}
	stores, _, releaseStores, err := ls.residency.Acquire()
	if err != nil {
		return nil, fmt.Errorf("acquire swarm stores for ExportSwarmProofs(%s): %w", swarmID, err)
	}
	defer releaseStores()

	ls.mu.RLock()
	snap := ls.snapshotLocked()
	vault := ls.vault
	arts := ls.artifacts
	vaultTrusted := ls.trustedLifecycleAuthoritiesLocked()
	ls.mu.RUnlock()

	out := &ProofExportBundle{
		SwarmID:       snap.SwarmID,
		GoalID:        snap.NexumGoalID,
		PlanHead:      snap.NexumPlanHead,
		ExportedAtUTC: time.Now().UTC(),
		AllVerified:   true,
	}

	// Build task selection list.
	var taskNames []string
	if len(req.TaskNames) > 0 {
		seen := make(map[string]bool, len(req.TaskNames))
		for _, raw := range req.TaskNames {
			tn := sanitizeName(raw)
			if tn == "" || seen[tn] {
				continue
			}
			if _, ok := snap.Tasks[tn]; !ok {
				return nil, fmt.Errorf("task %q not found in swarm %s", raw, swarmID)
			}
			seen[tn] = true
			taskNames = append(taskNames, tn)
		}
	} else {
		taskNames = slices.Clone(snap.TaskOrder)
	}

	// 1. Export & parallel batch offline-verify finalized TaskHandoffV3s + unique Artifacts.
	type exportedTaskJob struct {
		itemIdx    int
		taskID     string
		resultHash string
		handoff    nex.TaskHandoffV3
	}
	var (
		handoffJobs   []exportedTaskJob
		batchHandoffs []nex.TaskHandoffV3
		batchPins     []nex.TaskHandoffV3Pins
	)
	for _, tn := range taskNames {
		t := snap.Tasks[tn]
		if t == nil || t.Result == nil {
			continue
		}
		item := ExportedTaskHandoff{
			TaskName:   t.Name,
			TaskID:     t.TaskID,
			ProtocolID: t.ProtocolID,
			Head:       t.Result.Head,
			ResultHash: nex.Hash(*t.Result),
			Outcome:    t.Result.Outcome,
		}
		claimV3, ok := vault.ClaimV3(taskResultProtocolID(t))
		if !ok {
			item.Error = "missing V3 claim signature in vault"
			failedOutcomeHandoff(snap.SwarmID, item.TaskID, item.ResultHash)
			out.AllVerified = false
			out.TaskHandoffs = append(out.TaskHandoffs, item)
			continue
		}
		ho, expErr := stores.Coordination.ExportHandoffV3(claimV3, t.Result.Head, nex.TrustedSoDContextV3{RequireCausalSoD: claimV3.RequireCausalSoD})
		if expErr != nil {
			item.Error = expErr.Error()
			failedOutcomeHandoff(snap.SwarmID, item.TaskID, item.ResultHash)
			out.AllVerified = false
			out.TaskHandoffs = append(out.TaskHandoffs, item)
			continue
		}
		item.Handoff = ho
		idx := len(out.TaskHandoffs)
		out.TaskHandoffs = append(out.TaskHandoffs, item)
		handoffJobs = append(handoffJobs, exportedTaskJob{
			itemIdx:    idx,
			taskID:     t.TaskID,
			resultHash: item.ResultHash,
			handoff:    ho,
		})
		batchHandoffs = append(batchHandoffs, ho)
		batchPins = append(batchPins, nex.TaskHandoffV3Pins{
			ExpectedTaskID:     t.TaskID,
			ExpectedResultHash: item.ResultHash,
			ExpectedGoalID:     snap.NexumGoalID,
			SoDContext:         nex.TrustedSoDContextV3{RequireCausalSoD: claimV3.RequireCausalSoD},
		})
	}

	if len(handoffJobs) > 0 {
		proofCache := DefaultProofCache()
		verResults, verErrs := VerifyTaskHandoffsV3PerItemCached(proofCache, batchHandoffs, batchPins, runtime.GOMAXPROCS(0))

		uniqueDigests := make([]string, 0)
		seenDigest := make(map[string]bool)
		for j := range handoffJobs {
			if verErrs[j] != nil {
				continue
			}
			for _, art := range verResults[j].Artifacts {
				if !seenDigest[art.Digest] {
					seenDigest[art.Digest] = true
					uniqueDigests = append(uniqueDigests, art.Digest)
				}
			}
		}
		artErrByDigest := make(map[string]error, len(uniqueDigests))
		if len(uniqueDigests) > 0 {
			artErrs := make([]error, len(uniqueDigests))
			runParallelRange(len(uniqueDigests), runtime.GOMAXPROCS(0), func(i int) {
				artErrs[i] = VerifyArtifactStoreCached(proofCache, arts, uniqueDigests[i])
			})
			for i, d := range uniqueDigests {
				if artErrs[i] != nil {
					artErrByDigest[d] = artErrs[i]
				}
			}
		}

		for j, job := range handoffJobs {
			item := &out.TaskHandoffs[job.itemIdx]
			if verErrs[j] != nil {
				item.Error = verErrs[j].Error()
				failedOutcomeHandoff(snap.SwarmID, item.TaskID, item.ResultHash)
				out.AllVerified = false
				continue
			}
			artOK := true
			for _, art := range verResults[j].Artifacts {
				if gErr := artErrByDigest[art.Digest]; gErr != nil {
					artOK = false
					item.Error = fmt.Sprintf("artifact %s (%s) verification failed: %v", art.Slot, art.Digest, gErr)
					out.AllVerified = false
					break
				}
			}
			item.Verified = artOK
			if artOK {
				indexOutcomeHandoff(snap.SwarmID, job.handoff, job.resultHash, true)
			} else {
				failedOutcomeHandoff(snap.SwarmID, item.TaskID, item.ResultHash)
			}
		}
	}

	// Build accord selection list.
	var gateIDs []string
	if len(req.AccordGateIDs) > 0 {
		seen := make(map[string]bool, len(req.AccordGateIDs))
		for _, raw := range req.AccordGateIDs {
			gid := sanitizeName(raw)
			if gid == "" || seen[gid] {
				continue
			}
			if _, ok := snap.Accords[gid]; !ok {
				return nil, fmt.Errorf("accord %q not found in swarm %s", raw, swarmID)
			}
			seen[gid] = true
			gateIDs = append(gateIDs, gid)
		}
	} else {
		gateIDs = slices.Clone(snap.AccordOrder)
	}

	// 2. Export & parallel offline-verify V3AccordExportBundles + attested/associated ProtocolV3EvidenceBundles.
	type accordVerifyJob struct {
		itemIdx  int
		accordID string
		head     string
		bundle   nex.V3AccordExportBundle
	}
	type protoVerifyJob struct {
		itemIdx int
		bundle  nex.ProtocolV3EvidenceBundle
		pins    nex.ProtocolV3EvidencePins
	}
	var (
		accordJobs []accordVerifyJob
		protoJobs  []protoVerifyJob
	)
	seenProtoEv := make(map[string]bool)
	for _, gid := range gateIDs {
		ac := snap.Accords[gid]
		if ac == nil || ac.AccordID == "" {
			continue
		}
		item := ExportedAccordBundle{
			GateID:                 ac.GateID,
			AccordID:               ac.AccordID,
			Phase:                  ac.Phase,
			Head:                   ac.Head,
			Sealed:                 ac.Privacy == BallotPrivacyTwoPhaseSealed || ac.Privacy == BallotPrivacyThresholdPaillier || IsV3AccordPrivacy(ac.Privacy),
			FallbackWinner:         ac.FallbackWinner,
			FallbackReason:         ac.FallbackReason,
			EngineFallbackNonTally: ac.Phase == nex.AccordPhaseDeadlocked && ac.FallbackWinner != "",
		}
		if IsV3AccordPrivacy(ac.Privacy) && ac.Phase == nex.AccordPhaseExpired {
			item.Verified = true
			out.AccordBundles = append(out.AccordBundles, item)
			continue
		}
		bundle, expErr := stores.Accords.ExportBundle(ac.AccordID)
		if expErr != nil && IsV3AccordPrivacy(ac.Privacy) && m != nil {
			if ac.Privacy == BallotPrivacyThresholdPaillier || ac.ThresholdT > 0 {
				if tb, tErr := m.V3Accords().ExportThresholdBundle(swarmID, ac.GateID); tErr == nil {
					bundle = nex.NewV3ThresholdAccordExportBundle(tb)
					expErr = nil
				}
			} else if sb, sErr := m.V3Accords().ExportBundle(swarmID, ac.GateID); sErr == nil {
				bundle = nex.NewV3TwoPhaseSealedAccordExportBundle(sb)
				expErr = nil
			}
		}
		if expErr != nil {
			item.Error = expErr.Error()
			out.AllVerified = false
			out.AccordBundles = append(out.AccordBundles, item)
			continue
		}
		item.Bundle = bundle
		aIdx := len(out.AccordBundles)
		out.AccordBundles = append(out.AccordBundles, item)
		accordJobs = append(accordJobs, accordVerifyJob{
			itemIdx:  aIdx,
			accordID: ac.AccordID,
			head:     ac.Head,
			bundle:   bundle,
		})

		slotByID := v3BundleEvidenceSlots(bundle)
		for _, at := range v3BundleAttestPayloads(bundle) {
			if at.ProtocolV3 == nil {
				continue
			}
			evID := at.EvidenceID
			pb := *at.ProtocolV3
			slot := slotByID[evID]
			protoID := firstNonEmptyStr(slot.ProtocolID, pb.Spec.ProtocolID, pb.Terminal.ProtocolID)
			dedupKey := gid + ":" + evID + ":" + protoID
			if seenProtoEv[dedupKey] {
				continue
			}
			seenProtoEv[dedupKey] = true

			pHead, _ := pb.Terminal.Digest()
			pHead = firstNonEmptyStr(pHead, slot.ExpectedHead, pb.Terminal.TranscriptDigest)
			expAuth := nonEmpty(slot.ExpectedAuthority, pb.Authority.ID())
			epIdx := len(out.EvidenceProtocolBundles)
			out.EvidenceProtocolBundles = append(out.EvidenceProtocolBundles, ExportedEvidenceProtocolBundle{
				GateID:     gid,
				EvidenceID: evID,
				ProtocolID: protoID,
				Head:       pHead,
				Bundle:     pb,
			})
			protoJobs = append(protoJobs, protoVerifyJob{
				itemIdx: epIdx,
				bundle:  pb,
				pins: nex.ProtocolV3EvidencePins{
					ExpectedProtocolID: protoID,
					ExpectedAuthority:  expAuth,
					ExpectedHead:       slot.ExpectedHead,
					SoDContext:         nex.TrustedSoDContextV3{RequireCausalSoD: pb.Terminal.RequireCausalSoD || slot.RequireCausalSoD},
				},
			})
		}

		for _, ep := range ac.EvidenceProtocols {
			dedupKey := gid + ":" + ep.ID + ":" + ep.ProtocolID
			if seenProtoEv[dedupKey] || ep.ProtocolID == "" {
				continue
			}
			pb, pErr := stores.Protocols.ExportBundle(ep.ProtocolID)
			if pErr != nil {
				continue
			}
			seenProtoEv[dedupKey] = true
			pHead, _ := pb.Terminal.Digest()
			pHead = firstNonEmptyStr(pHead, ep.ExpectedHead, pb.Terminal.TranscriptDigest, ep.ProtocolID)
			expAuth := nonEmpty(ep.ExpectedAuthority, pb.Authority.ID())
			epIdx := len(out.EvidenceProtocolBundles)
			out.EvidenceProtocolBundles = append(out.EvidenceProtocolBundles, ExportedEvidenceProtocolBundle{
				GateID:     gid,
				EvidenceID: ep.ID,
				ProtocolID: ep.ProtocolID,
				Head:       pHead,
				Bundle:     pb,
			})
			protoJobs = append(protoJobs, protoVerifyJob{
				itemIdx: epIdx,
				bundle:  pb,
				pins: nex.ProtocolV3EvidencePins{
					ExpectedProtocolID: ep.ProtocolID,
					ExpectedAuthority:  expAuth,
					ExpectedHead:       ep.ExpectedHead,
					SoDContext:         nex.TrustedSoDContextV3{RequireCausalSoD: pb.Terminal.RequireCausalSoD},
				},
			})
		}
	}

	if len(accordJobs) > 0 || len(protoJobs) > 0 {
		proofCache := DefaultProofCache()
		type accordRes struct {
			verified bool
			guards   []nex.OptionGuardStatus
			errStr   string
		}
		type protoRes struct {
			verified bool
			phase    string
			errStr   string
		}
		accordResults := make([]accordRes, len(accordJobs))
		protoResults := make([]protoRes, len(protoJobs))

		totalJobs := len(accordJobs) + len(protoJobs)
		runParallelRange(totalJobs, runtime.GOMAXPROCS(0), func(i int) {
			if i < len(accordJobs) {
				job := accordJobs[i]
				expectedHead := job.head
				if job.bundle.WireKind == nex.WireKindAccordPublicV3 {
					expectedHead = ""
				}
				view, verErr := VerifyV3AccordBundleCached(proofCache, job.bundle, job.accordID, expectedHead, nex.TrustedSoDContextV3{})
				if verErr != nil {
					accordResults[i] = accordRes{errStr: verErr.Error()}
					return
				}
				accordResults[i] = accordRes{
					verified: true,
					guards:   evaluateOptionGuardsFromBundleAndFacts(job.bundle, view.Evidence),
				}
				return
			}
			job := protoJobs[i-len(accordJobs)]
			pFact, pvErr := VerifyProtocolV3EvidenceBundleCached(proofCache, job.bundle, job.pins)
			if pvErr != nil {
				protoResults[i-len(accordJobs)] = protoRes{errStr: pvErr.Error()}
				return
			}
			protoResults[i-len(accordJobs)] = protoRes{verified: true, phase: pFact.ProtocolPhase}
		})

		for i, job := range accordJobs {
			res := accordResults[i]
			item := &out.AccordBundles[job.itemIdx]
			if !res.verified {
				item.Error = res.errStr
				out.AllVerified = false
			} else {
				item.Verified = true
				item.GuardStatuses = res.guards
			}
		}
		for i, job := range protoJobs {
			res := protoResults[i]
			item := &out.EvidenceProtocolBundles[job.itemIdx]
			if !res.verified {
				item.Error = res.errStr
				out.AllVerified = false
			} else {
				item.Phase = res.phase
				item.Verified = true
			}
		}
	}

	// 2b. Export & offline-verify TaskLifecycleReceipts for skipped/cancelled/superseded/bypassed tasks.
	trustedAuthorities, authErr := resolveSwarmTrustedLifecycleAuthorities(stores, snap, vaultTrusted)
	var lifecycleTaskOrder []*TaskRecord
	if len(req.TaskNames) > 0 {
		for _, tn := range taskNames {
			if t := snap.Tasks[tn]; t != nil {
				lifecycleTaskOrder = append(lifecycleTaskOrder, t)
			}
		}
	} else {
		lifecycleTaskOrder = orderedTasksFromSnapshot(snap)
	}
	for _, t := range lifecycleTaskOrder {
		if t == nil {
			continue
		}
		if t.LifecycleReceipt != nil {
			r := *cloneTaskLifecycleReceiptPtr(t.LifecycleReceipt)
			out.LifecycleReceipts = append(out.LifecycleReceipts, r)
			if authErr != nil || verifySwarmTaskLifecycleReceipt(t, snap.SwarmID, &r, trustedAuthorities) != nil {
				out.AllVerified = false
			}
		} else if IsTaskOmittedFromActiveTotal(t.Status) {
			out.AllVerified = false
		}
	}
	if len(out.LifecycleReceipts) > 0 && len(trustedAuthorities) > 0 {
		out.ClaimedLifecycleAuthorities = trustedAuthorities
	}

	// 3. Optionally export & parallel-verify ChildSwarmProofRollups (and nested child proofs).
	if req.IncludeChildren {
		type childRef struct {
			childID    string
			parentTask string
			task       *TaskRecord
		}
		var childRefs []childRef
		seenChild := make(map[string]bool)
		addChild := func(cid, parentTask string, t *TaskRecord) {
			cid = strings.TrimSpace(cid)
			if cid == "" || seenChild[cid] {
				return
			}
			seenChild[cid] = true
			childRefs = append(childRefs, childRef{childID: cid, parentTask: parentTask, task: t})
		}
		for _, tn := range taskNames {
			t := snap.Tasks[tn]
			if t == nil {
				continue
			}
			if t.DelegatedChildSwarmID != "" {
				addChild(t.DelegatedChildSwarmID, tn, t)
			}
			for _, cid := range t.ChildSwarmIDs {
				addChild(cid, tn, t)
			}
		}
		if len(req.TaskNames) == 0 {
			m.mu.RLock()
			for cid, cls := range m.swarms {
				if cls == nil || cid == swarmID {
					continue
				}
				cls.mu.RLock()
				isDirectChild := cls.aggregate.Hydrated() && cls.aggregate.Lineage() != nil && cls.aggregate.Lineage().ParentSwarmID == swarmID
				pTask := ""
				if isDirectChild {
					pTask = cls.aggregate.Lineage().ParentTaskName
				}
				cls.mu.RUnlock()
				if isDirectChild {
					addChild(cid, pTask, snap.Tasks[pTask])
				}
			}
			m.mu.RUnlock()
		}

		if len(childRefs) > 0 {
			out.ChildRollups = make([]ExportedChildRollup, len(childRefs))
			childFailed := make([]bool, len(childRefs))
			var wg sync.WaitGroup
			for i, cr := range childRefs {
				i, cr := i, cr
				wg.Add(1)
				go func() {
					defer wg.Done()
					item := ExportedChildRollup{
						ChildSwarmID:   cr.childID,
						ParentTaskName: cr.parentTask,
					}
					var rollup *ChildSwarmProofRollup
					var rollupRaw []byte
					var childArts *ArtifactStore
					var childCoordPub nex.Public
					var hasCoordPub bool
					hasLocal := false

					if childLS, localErr := m.getLiveShallow(cr.childID); localErr == nil && childLS != nil {
						hasLocal = true
						if m.ensureVaultAndArtifacts(childLS) == nil {
							childLS.mu.RLock()
							childArts = childLS.artifacts
							if childLS.vault != nil {
								if pub, ok, pErr := childLS.vault.PublicKey(RoleCoordinator); pErr == nil && ok {
									childCoordPub = pub
									hasCoordPub = true
								}
							}
							childLS.mu.RUnlock()
						}
					}

					if cr.task != nil {
						if ref, ok := cr.task.Artifacts["child_rollup:"+cr.childID]; ok && ref.Digest != "" {
							item.RollupSHA256 = ref.Digest
							if raw, gErr := arts.GetByDigest(ref.Digest); gErr == nil {
								var parsed ChildSwarmProofRollup
								if uErr := json.Unmarshal(raw, &parsed); uErr == nil {
									rollup = &parsed
									rollupRaw = raw
								}
							}
						}
						if !hasCoordPub && cr.task.Assignee != "" {
							if pub, ok, pErr := vault.PublicKey(cr.task.Assignee); pErr == nil && ok {
								childCoordPub = pub
								hasCoordPub = true
							}
						}
					}

					if rollup == nil {
						if built, raw, bErr := m.buildChildSwarmProofRollup(swarmID, cr.parentTask, "", 0, cr.childID); bErr == nil {
							rollup = built
							rollupRaw = raw
							sum := sha256.Sum256(raw)
							item.RollupSHA256 = hex.EncodeToString(sum[:])
						} else {
							item.Error = fmt.Sprintf("build child rollup for %s: %v", cr.childID, bErr)
							childFailed[i] = true
						}
					}

					if rollup != nil {
						item.Rollup = rollup
						if item.RollupSHA256 == "" && len(rollupRaw) > 0 {
							sum := sha256.Sum256(rollupRaw)
							item.RollupSHA256 = hex.EncodeToString(sum[:])
						}
						if hasCoordPub {
							var verifyStores []*ArtifactStore
							if arts != nil {
								verifyStores = append(verifyStores, arts)
							}
							if childArts != nil {
								verifyStores = append(verifyStores, childArts)
							}
							if _, vErr := verifyChildSwarmProofRollupWithArtifacts(rollup, childCoordPub, verifyStores...); vErr != nil {
								item.Error = fmt.Sprintf("verify child rollup signature: %v", vErr)
								childFailed[i] = true
							} else {
								item.Verified = true
							}
						} else {
							item.Error = "missing child coordinator public key for rollup verification"
							childFailed[i] = true
						}
					}

					if hasLocal {
						if subProofs, subErr := m.exportSwarmProofsRecursive(ExportProofsRequest{
							SwarmID:         cr.childID,
							IncludeChildren: true,
						}, visited); subErr == nil && subProofs != nil {
							item.ChildProofs = subProofs
							if !subProofs.AllVerified {
								childFailed[i] = true
							}
						}
					}
					out.ChildRollups[i] = item
				}()
			}
			wg.Wait()
			for _, failed := range childFailed {
				if failed {
					out.AllVerified = false
					break
				}
			}
		}
	}

	return out, nil
}

func v3BundleEvidenceSlots(bundle nex.V3AccordExportBundle) map[string]nex.EvidenceSlot {
	var raw []nex.EvidenceSlot
	switch bundle.WireKind {
	case nex.WireKindAccordPublicV3:
		if bundle.Public != nil {
			raw = bundle.Public.Spec.Evidence
		}
	case nex.WireKindAccordTwoPhaseSealedV3:
		if bundle.TwoPhaseSealed != nil {
			raw = bundle.TwoPhaseSealed.Spec.Evidence
		}
	case nex.WireKindAccordThresholdV3:
		if bundle.Threshold != nil {
			raw = bundle.Threshold.Accord.Spec.Evidence
		}
	}
	out := make(map[string]nex.EvidenceSlot, len(raw))
	for _, slot := range raw {
		out[slot.ID] = slot
	}
	return out
}

func v3BundleAttestPayloads(bundle nex.V3AccordExportBundle) []nex.AttestPayload {
	var out []nex.AttestPayload
	switch bundle.WireKind {
	case nex.WireKindAccordPublicV3:
		if bundle.Public != nil {
			for _, at := range bundle.Public.Attests {
				out = append(out, at.Payload)
			}
		}
	case nex.WireKindAccordTwoPhaseSealedV3:
		if bundle.TwoPhaseSealed != nil {
			for _, at := range bundle.TwoPhaseSealed.Attests {
				out = append(out, at.Payload)
			}
		}
	case nex.WireKindAccordThresholdV3:
		if bundle.Threshold != nil {
			for _, at := range bundle.Threshold.Accord.Attests {
				out = append(out, at.Payload)
			}
		}
	}
	return out
}
