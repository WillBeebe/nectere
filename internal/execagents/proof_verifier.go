package execagents

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nexum/v3/nex"
)

// TaskHandoffVerifyInput wraps one finalized Nexum TaskHandoff with independent
// task/result pins and optional artifact raw bytes (base64) for SHA-256 checking.
type TaskHandoffVerifyInput struct {
	Name                string            `json:"name,omitempty"`
	Handoff             nex.TaskHandoff   `json:"handoff"`
	ExpectedTaskID      string            `json:"expected_task_id"`
	ExpectedResultHash  string            `json:"expected_result_hash"`
	ArtifactBytesBase64 map[string]string `json:"artifact_bytes_base64,omitempty"` // slot or digest -> base64 raw bytes
}

// AccordBundleVerifyInput wraps one terminal Nexum AccordBundle with expected
// ID/head pins and optional policy_hash check.
type AccordBundleVerifyInput struct {
	Name               string           `json:"name,omitempty"`
	Bundle             nex.AccordBundle `json:"bundle"`
	ExpectedAccordID   string           `json:"expected_accord_id"`
	ExpectedHead       string           `json:"expected_head"`
	ExpectedPolicyHash string           `json:"expected_policy_hash,omitempty"`
}

// RollupHandoffRef mirrors swarm.RollupHandoffRef for offline verification.
type RollupHandoffRef struct {
	TaskName      string          `json:"task_name"`
	TaskID        string          `json:"task_id"`
	ProtocolID    string          `json:"protocol_id"`
	Generation    uint64          `json:"generation"`
	Head          string          `json:"head"`
	Outcome       nex.TaskOutcome `json:"outcome"`
	ResultHash    string          `json:"result_hash"`
	WorkerPubID   string          `json:"worker_pub_id,omitempty"`
	WitnessPubIDs []string        `json:"witness_pub_ids,omitempty"`
}

// RollupAccordRef mirrors swarm.RollupAccordRef for offline verification.
type RollupAccordRef struct {
	GateID          string          `json:"gate_id"`
	AccordID        string          `json:"accord_id"`
	Head            string          `json:"head"`
	Phase           nex.AccordPhase `json:"phase"`
	WinningOptionID string          `json:"winning_option_id,omitempty"`
	Sealed          bool            `json:"sealed,omitempty"`
}

// ChildRollupRef mirrors swarm.ChildRollupRef for offline verification.
type ChildRollupRef struct {
	ChildSwarmID            string          `json:"child_swarm_id"`
	ChildGoalID             string          `json:"child_goal_id"`
	ChildPlanHead           string          `json:"child_plan_head"`
	ChildStatus             string          `json:"child_status"`
	RollupArtifactSHA256    string          `json:"rollup_artifact_sha256"`
	RemoteProofBundleSHA256 string          `json:"remote_proof_bundle_sha256,omitempty"`
	LeafCount               int             `json:"leaf_count"`
	ResourceTotals          nex.ResourceUse `json:"resource_totals"`
}

// ChildSwarmProofRollup mirrors swarm.ChildSwarmProofRollup's exact wire schema
// so Ed25519 signature preimages verify identically offline without importing internal/swarm.
type ChildSwarmProofRollup struct {
	Version                         int                `json:"version"`
	ParentSwarmID                   string             `json:"parent_swarm_id"`
	ParentTaskName                  string             `json:"parent_task_name"`
	ParentTaskID                    string             `json:"parent_task_id"`
	ParentGeneration                uint64             `json:"parent_generation"`
	DelegationGrantHash             string             `json:"delegation_grant_hash"`
	ChildSwarmID                    string             `json:"child_swarm_id"`
	ChildGoalID                     string             `json:"child_goal_id"`
	ChildPlanHead                   string             `json:"child_plan_head"`
	ChildStatus                     string             `json:"child_status"`
	DirectLeafHandoffs              []RollupHandoffRef `json:"direct_leaf_handoffs"`
	DirectChildRollups              []ChildRollupRef   `json:"direct_child_rollups,omitempty"`
	AccordBundles                   []RollupAccordRef  `json:"accord_bundles,omitempty"`
	DescendantWorkerPubIDs          []string           `json:"descendant_worker_pub_ids,omitempty"`
	DescendantWorkersArtifactSHA256 string             `json:"descendant_workers_artifact_sha256,omitempty"`
	DescendantWorkersEncoding       string             `json:"descendant_workers_encoding,omitempty"`
	DescendantWorkerConvIDs         []string           `json:"descendant_worker_conv_ids"`
	DescendantWorkersDigest         string             `json:"descendant_workers_digest"`
	DescendantWorkerCount           int                `json:"descendant_worker_count"`
	ResourceTotals                  nex.ResourceUse    `json:"resource_totals"`
	SealedAtUTC                     string             `json:"sealed_at_utc"`
	SignatureHex                    string             `json:"signature_hex"`
}

// ChildRollupVerifyInput carries one ChildSwarmProofRollup + child coordinator Ed25519 public key.
type ChildRollupVerifyInput struct {
	Name                             string                `json:"name,omitempty"`
	Rollup                           ChildSwarmProofRollup `json:"rollup"`
	ChildCoordinatorPub              nex.Public            `json:"child_coordinator_pub"`
	DescendantWorkersArtifactGzipB64 string                `json:"descendant_workers_artifact_gzip_base64,omitempty"`
	AncestorWitnessPubIDs            []string              `json:"ancestor_witness_pub_ids,omitempty"`
}

// ReleasedRationaleRecord mirrors swarm.ReleasedRationale.
type ReleasedRationaleRecord struct {
	Author        string `json:"author,omitempty"`
	Text          string `json:"text"`
	RationaleHash string `json:"rationale_hash,omitempty"`
	Salt          string `json:"salt,omitempty"`
	Verified      bool   `json:"verified"`
}

// ReleasedRationalesVerifyInput verifies released rationales from a sealed_paillier Accord.
type ReleasedRationalesVerifyInput struct {
	Name                   string                    `json:"name,omitempty"`
	GateID                 string                    `json:"gate_id,omitempty"`
	RevealRationaleAuthors bool                      `json:"reveal_rationale_authors"`
	ParticipatingCount     int                       `json:"participating_count"`
	CommittedHashes        []string                  `json:"committed_hashes,omitempty"`
	Rationales             []ReleasedRationaleRecord `json:"rationales"`
}

// CausalSoDVerifyInput wraps a Nexum v3 CausalSoDProofBundle with optional
// minimum actor/stage cardinalities for offline DAG SoD verification.
type CausalSoDVerifyInput struct {
	Name      string                   `json:"name,omitempty"`
	Bundle    nex.CausalSoDProofBundle `json:"bundle"`
	MinActors int                      `json:"min_actors,omitempty"`
	MinStages int                      `json:"min_stages,omitempty"`
}

// TwoPhaseSealedAccordVerifyInput wraps a Nexum v3 TwoPhaseSealedAccordBundle
// with optional expected AccordID, SpecDigest, FreezeCommitment, and winner pins.
type TwoPhaseSealedAccordVerifyInput struct {
	Name                           string                         `json:"name,omitempty"`
	Bundle                         nex.TwoPhaseSealedAccordBundle `json:"bundle"`
	ExpectedAccordID               string                         `json:"expected_accord_id,omitempty"`
	ExpectedSpecDigest             string                         `json:"expected_spec_digest,omitempty"`
	ExpectedFreezeCommitmentDigest string                         `json:"expected_freeze_commitment_digest,omitempty"`
	ExpectedWinningOptionID        string                         `json:"expected_winning_option_id,omitempty"`
	RequireTallied                 bool                           `json:"require_tallied,omitempty"`
}

// TwoPhaseThresholdAccordVerifyInput wraps a Nexum v3 TwoPhaseThresholdAccordBundle
// (threshold Paillier Chaum-Pedersen partial decryptions) with optional pins and
// optional quorum-certified EpochCommit checkpoint anchoring.
type TwoPhaseThresholdAccordVerifyInput struct {
	Name                           string                            `json:"name,omitempty"`
	Bundle                         nex.TwoPhaseThresholdAccordBundle `json:"bundle"`
	ExpectedAccordID               string                            `json:"expected_accord_id,omitempty"`
	ExpectedSpecDigest             string                            `json:"expected_spec_digest,omitempty"`
	ExpectedFreezeCommitmentDigest string                            `json:"expected_freeze_commitment_digest,omitempty"`
	ExpectedWinningOptionID        string                            `json:"expected_winning_option_id,omitempty"`
	ExpectedTallyDigest            string                            `json:"expected_tally_digest,omitempty"`
	AuthoritySet                   *nex.AuthoritySet                 `json:"authority_set,omitempty"`
	AuthorityMembers               []nex.AuthorityMember             `json:"authority_members,omitempty"`
	AnchoredCheckpoint             *nex.CertifiedCheckpoint          `json:"anchored_checkpoint,omitempty"`
}

// StreamingWorkReportVerifyInput wraps a Nexum v3 StreamingWorkReport with
// signer WorkerPub verification and optional strict seal, chunk-byte, and
// ReplicatedAuthorityLog checkpoint anchor verification.
type StreamingWorkReportVerifyInput struct {
	Name               string                   `json:"name,omitempty"`
	Report             *nex.StreamingWorkReport `json:"report"`
	WorkerPub          nex.Public               `json:"worker_pub"`
	ExpectedTaskID     string                   `json:"expected_task_id,omitempty"`
	ExpectedGeneration uint64                   `json:"expected_generation,omitempty"`
	ExpectedSealedRoot string                   `json:"expected_sealed_root,omitempty"`
	Strict             bool                     `json:"strict,omitempty"`
	MinCheckpoints     int                      `json:"min_checkpoints,omitempty"`
	ChunkBytesBase64   map[uint64]string        `json:"chunk_bytes_base64,omitempty"`
	AuthoritySet       *nex.AuthoritySet        `json:"authority_set,omitempty"`
	AuthorityMembers   []nex.AuthorityMember    `json:"authority_members,omitempty"`
	AnchoredCheckpoint *nex.CertifiedCheckpoint `json:"anchored_checkpoint,omitempty"`
}

// ProtocolV3TranscriptVerifyInput wraps a Nexum v3 ProtocolSpecV3 and
// ProtocolV3Transcript with optional CausalSoDProofBundle (wired through
// CausalSoDGraph + CausalSoDValidator) and optional CertifiedCheckpoint anchor.
type ProtocolV3TranscriptVerifyInput struct {
	Name               string                    `json:"name,omitempty"`
	Spec               nex.ProtocolSpecV3        `json:"spec"`
	Transcript         nex.ProtocolV3Transcript  `json:"transcript"`
	CausalSoD          *nex.CausalSoDProofBundle `json:"causal_sod,omitempty"`
	ExpectedProtocolID string                    `json:"expected_protocol_id,omitempty"`
	AuthoritySet       *nex.AuthoritySet         `json:"authority_set,omitempty"`
	AuthorityMembers   []nex.AuthorityMember     `json:"authority_members,omitempty"`
	AnchoredCheckpoint *nex.CertifiedCheckpoint  `json:"anchored_checkpoint,omitempty"`
}

// EpochChainVerifyInput verifies a consensus AuthoritySet's QuorumCertificate,
// EpochCommit chain or subchain, or CertifiedCheckpoints offline.
type EpochChainVerifyInput struct {
	Name              string                    `json:"name,omitempty"`
	AuthoritySet      *nex.AuthoritySet         `json:"authority_set,omitempty"`
	AuthorityMembers  []nex.AuthorityMember     `json:"authority_members,omitempty"`
	QuorumCert        *nex.QuorumCertificate    `json:"quorum_cert,omitempty"`
	Commits           []nex.EpochCommit         `json:"commits,omitempty"`
	AnchorPrevHash    string                    `json:"anchor_prev_hash,omitempty"`
	StartHeight       uint64                    `json:"start_height,omitempty"`
	Checkpoints       []nex.CertifiedCheckpoint `json:"checkpoints,omitempty"`
	ExpectedClusterID string                    `json:"expected_cluster_id,omitempty"`
	ExpectedStateRoot string                    `json:"expected_state_root,omitempty"`
}

// ProofVerifierPayload is the turn input for crypto-proof-verifier.
type ProofVerifierPayload struct {
	SwarmID                  string                               `json:"swarm_id,omitempty"`
	TaskName                 string                               `json:"task_name,omitempty"`
	VerifySwarmID            string                               `json:"verify_swarm_id,omitempty"` // optional sidecar POST /api/swarms/{id}/verify
	Recursive                bool                                 `json:"recursive,omitempty"`
	Workers                  int                                  `json:"workers,omitempty"`
	TaskHandoffs             []TaskHandoffVerifyInput             `json:"task_handoffs,omitempty"`
	AccordBundles            []AccordBundleVerifyInput            `json:"accord_bundles,omitempty"`
	ChildRollups             []ChildRollupVerifyInput             `json:"child_rollups,omitempty"`
	ReleasedRationales       []ReleasedRationalesVerifyInput      `json:"released_rationales,omitempty"`
	CausalSoDBundles         []CausalSoDVerifyInput               `json:"causal_sod_bundles,omitempty"`
	TwoPhaseSealedAccords    []TwoPhaseSealedAccordVerifyInput    `json:"two_phase_sealed_accords,omitempty"`
	TwoPhaseThresholdAccords []TwoPhaseThresholdAccordVerifyInput `json:"two_phase_threshold_accords,omitempty"`
	StreamingWorkReports     []StreamingWorkReportVerifyInput     `json:"streaming_work_reports,omitempty"`
	ProtocolV3Transcripts    []ProtocolV3TranscriptVerifyInput    `json:"protocol_v3_transcripts,omitempty"`
	EpochChains              []EpochChainVerifyInput              `json:"epoch_chains,omitempty"`
	SubmitReview             bool                                 `json:"submit_review,omitempty"`
	PostFinding              bool                                 `json:"post_finding,omitempty"`
}

// ProofCheckItem reports the verification outcome of one cryptographic proof artifact.
type ProofCheckItem struct {
	Kind     string `json:"kind"` // task_handoff | accord_bundle | child_rollup | released_rationales | causal_sod | two_phase_sealed_accord | two_phase_threshold_accord | streaming_work_report | protocol_v3_transcript | epoch_chain | sidecar_swarm_verify
	Name     string `json:"name"`
	Verified bool   `json:"verified"`
	Detail   string `json:"detail,omitempty"`
	Error    string `json:"error,omitempty"`
}

// ProofVerifierResult is the structured deterministic verification summary.
type ProofVerifierResult struct {
	AllVerified     bool             `json:"all_verified"`
	TotalChecked    int              `json:"total_checked"`
	VerifiedCount   int              `json:"verified_count"`
	FailedCount     int              `json:"failed_count"`
	Items           []ProofCheckItem `json:"items"`
	ReviewSubmitted bool             `json:"review_submitted,omitempty"`
	FindingPosted   bool             `json:"finding_posted,omitempty"`
}

// ProofVerifierEngine implements Core-20 Agent "crypto-proof-verifier":
// 100% offline, zero-private-key, zero-LLM-token cryptographic verifier for
// Nexum TaskHandoffs, AccordBundles (including Paillier CDS94/GMR proofs),
// ChildSwarmProofRollups, and sealed Accord ReleasedRationales.
type ProofVerifierEngine struct{}

// NewProofVerifierEngine constructs a crypto-proof-verifier engine.
func NewProofVerifierEngine() *ProofVerifierEngine {
	return &ProofVerifierEngine{}
}

func (e *ProofVerifierEngine) Name() string { return "crypto-proof-verifier" }

func (e *ProofVerifierEngine) Capabilities() []string {
	return []string{
		"verify_task_handoffs",
		"verify_accord_bundle",
		"verify_child_rollup",
		"verify_released_rationales",
		"verify_causal_sod",
		"verify_two_phase_sealed_accord",
		"verify_two_phase_threshold_accord",
		"verify_streaming_work_report",
		"verify_protocol_v3_transcript",
		"verify_epoch_chain",
		"offline_zero_private_key",
	}
}

func (e *ProofVerifierEngine) HandleTurn(ctx context.Context, client SidecarClient, auth activeconv.ExecAuthEnvelope, req TurnRequest) (TurnResponse, error) {
	var payload ProofVerifierPayload
	if err := decodePayloadOrPrompt(req, &payload); err != nil {
		return TurnResponse{Action: "error", Summary: "invalid proof-verifier payload"}, fmt.Errorf("proof-verifier: parse payload: %w", err)
	}
	swarmID := firstNonEmpty(payload.SwarmID, req.SwarmID, auth.SwarmID)
	taskName := firstNonEmpty(payload.TaskName, req.TaskName)

	totalInputs := len(payload.TaskHandoffs) +
		len(payload.AccordBundles) +
		len(payload.ChildRollups) +
		len(payload.ReleasedRationales) +
		len(payload.CausalSoDBundles) +
		len(payload.TwoPhaseSealedAccords) +
		len(payload.TwoPhaseThresholdAccords) +
		len(payload.StreamingWorkReports) +
		len(payload.ProtocolV3Transcripts) +
		len(payload.EpochChains)
	if totalInputs == 0 && strings.TrimSpace(payload.VerifySwarmID) == "" {
		return TurnResponse{Action: "fail_closed", Summary: "no cryptographic proof inputs supplied"}, errors.New("proof-verifier: no proof inputs supplied (fail closed)")
	}

	result := ProofVerifierResult{AllVerified: true}
	record := func(item ProofCheckItem) {
		result.Items = append(result.Items, item)
		result.TotalChecked++
		if item.Verified {
			result.VerifiedCount++
		} else {
			result.FailedCount++
			result.AllVerified = false
		}
	}

	workers := payload.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	if workers > 64 {
		workers = 64
	}
	if workers < 1 {
		workers = 1
	}

	taskItems := make([]ProofCheckItem, len(payload.TaskHandoffs))
	accordItems := make([]ProofCheckItem, len(payload.AccordBundles))
	rollupItems := make([]ProofCheckItem, len(payload.ChildRollups))
	rationaleItems := make([]ProofCheckItem, len(payload.ReleasedRationales))
	causalItems := make([]ProofCheckItem, len(payload.CausalSoDBundles))
	tpSealedItems := make([]ProofCheckItem, len(payload.TwoPhaseSealedAccords))
	tpThreshItems := make([]ProofCheckItem, len(payload.TwoPhaseThresholdAccords))
	streamItems := make([]ProofCheckItem, len(payload.StreamingWorkReports))
	pv3Items := make([]ProofCheckItem, len(payload.ProtocolV3Transcripts))
	epochItems := make([]ProofCheckItem, len(payload.EpochChains))

	jobs := make([]func(), 0,
		len(payload.AccordBundles)+
			len(payload.ChildRollups)+
			len(payload.ReleasedRationales)+
			len(payload.CausalSoDBundles)+
			len(payload.TwoPhaseSealedAccords)+
			len(payload.TwoPhaseThresholdAccords)+
			len(payload.StreamingWorkReports)+
			len(payload.ProtocolV3Transcripts)+
			len(payload.EpochChains),
	)

	// 2. Offline verification of AccordBundles (Ed25519 + Paillier CDS94/GMR ZKP).
	for idx, ab := range payload.AccordBundles {
		idx, ab := idx, ab
		name := firstNonEmpty(ab.Name, fmt.Sprintf("accord_%d", idx+1))
		jobs = append(jobs, func() {
			accordItems[idx] = VerifyAccordBundleInput(name, ab)
		})
	}

	// 3. Offline verification of ChildSwarmProofRollups (v1/v2 + Ed25519 domain + cross-tree witness disjointness).
	for idx, cr := range payload.ChildRollups {
		idx, cr := idx, cr
		name := firstNonEmpty(cr.Name, cr.Rollup.ChildSwarmID, fmt.Sprintf("rollup_%d", idx+1))
		jobs = append(jobs, func() {
			rollupItems[idx] = VerifyChildRollupInput(name, cr)
		})
	}

	// 4. Offline verification of ReleasedRationales (salted domain hash + anonymity invariants).
	for idx, rr := range payload.ReleasedRationales {
		idx, rr := idx, rr
		name := firstNonEmpty(rr.Name, rr.GateID, fmt.Sprintf("rationales_%d", idx+1))
		jobs = append(jobs, func() {
			rationaleItems[idx] = VerifyReleasedRationalesInput(name, rr)
		})
	}

	// 5. Offline verification of Nexum v3 CausalSoDProofBundles.
	for idx, cs := range payload.CausalSoDBundles {
		idx, cs := idx, cs
		name := firstNonEmpty(cs.Name, fmt.Sprintf("causal_sod_%d", idx+1))
		jobs = append(jobs, func() {
			causalItems[idx] = VerifyCausalSoDInput(name, cs)
		})
	}

	// 6. Offline verification of Nexum v3 TwoPhaseSealedAccordBundles.
	for idx, tp := range payload.TwoPhaseSealedAccords {
		idx, tp := idx, tp
		name := firstNonEmpty(tp.Name, tp.ExpectedAccordID, tp.Bundle.Spec.AccordID, fmt.Sprintf("two_phase_sealed_%d", idx+1))
		jobs = append(jobs, func() {
			tpSealedItems[idx] = VerifyTwoPhaseSealedAccordInput(name, tp)
		})
	}

	// 7. Offline verification of Nexum v3 TwoPhaseThresholdAccordBundles.
	for idx, tt := range payload.TwoPhaseThresholdAccords {
		idx, tt := idx, tt
		name := firstNonEmpty(tt.Name, tt.ExpectedAccordID, tt.Bundle.Accord.Spec.AccordID, fmt.Sprintf("two_phase_threshold_%d", idx+1))
		jobs = append(jobs, func() {
			tpThreshItems[idx] = VerifyTwoPhaseThresholdAccordInput(name, tt)
		})
	}

	// 8. Offline verification of Nexum v3 StreamingWorkReports.
	for idx, sr := range payload.StreamingWorkReports {
		idx, sr := idx, sr
		taskID := ""
		if sr.Report != nil {
			taskID = sr.Report.TaskID
		}
		name := firstNonEmpty(sr.Name, sr.ExpectedTaskID, taskID, fmt.Sprintf("streaming_report_%d", idx+1))
		jobs = append(jobs, func() {
			streamItems[idx] = VerifyStreamingWorkReportInput(name, sr)
		})
	}

	// 9. Offline verification of Nexum v3 ProtocolV3Transcripts (+ CausalSoDValidator).
	for idx, pt := range payload.ProtocolV3Transcripts {
		idx, pt := idx, pt
		name := firstNonEmpty(pt.Name, pt.ExpectedProtocolID, pt.Spec.ProtocolID, pt.Transcript.ProtocolID, fmt.Sprintf("protocol_v3_%d", idx+1))
		jobs = append(jobs, func() {
			pv3Items[idx] = VerifyProtocolV3TranscriptInput(name, pt)
		})
	}

	// 10. Offline verification of Nexum v3 EpochCommit chains / QuorumCertificates / ReplicatedCheckpoints.
	for idx, ec := range payload.EpochChains {
		idx, ec := idx, ec
		name := firstNonEmpty(ec.Name, ec.ExpectedClusterID, fmt.Sprintf("epoch_chain_%d", idx+1))
		jobs = append(jobs, func() {
			epochItems[idx] = VerifyEpochChainInput(name, ec)
		})
	}

	// Execute Step 1 (TaskHandoffs) and Steps 2-10 concurrently via bounded workers.
	var stepWG sync.WaitGroup
	if len(payload.TaskHandoffs) > 0 {
		stepWG.Add(1)
		go func() {
			defer stepWG.Done()
			taskItems = VerifyTaskHandoffInputs(payload.TaskHandoffs, workers)
		}()
	}
	if len(jobs) > 0 {
		runParallelJobs(len(jobs), workers, func(i int) {
			jobs[i]()
		})
	}
	stepWG.Wait()

	for _, items := range [][]ProofCheckItem{
		taskItems,
		accordItems,
		rollupItems,
		rationaleItems,
		causalItems,
		tpSealedItems,
		tpThreshItems,
		streamItems,
		pv3Items,
		epochItems,
	} {
		for _, it := range items {
			record(it)
		}
	}

	// 11. Optional sidecar swarm verify delegation (if verify_swarm_id requested).
	mcpCalls := 0
	if targetSwarm := strings.TrimSpace(payload.VerifySwarmID); targetSwarm != "" {
		if client == nil {
			record(ProofCheckItem{
				Kind:     "sidecar_swarm_verify",
				Name:     targetSwarm,
				Verified: false,
				Error:    "sidecar client unavailable",
			})
		} else {
			var sidecarResp struct {
				AllVerified  bool `json:"all_verified"`
				TotalChecked int  `json:"total_checked"`
			}
			err := client.PostJSON(ctx, fmt.Sprintf("/api/swarms/%s/verify", url.PathEscape(targetSwarm)), map[string]any{
				"recursive": payload.Recursive,
				"raw":       false,
			}, &sidecarResp)
			if err != nil {
				record(ProofCheckItem{Kind: "sidecar_swarm_verify", Name: targetSwarm, Verified: false, Error: err.Error()})
			} else if !sidecarResp.AllVerified {
				record(ProofCheckItem{Kind: "sidecar_swarm_verify", Name: targetSwarm, Verified: false, Error: fmt.Sprintf("sidecar VerifySwarm reported all_verified=false (checked=%d)", sidecarResp.TotalChecked)})
			} else {
				record(ProofCheckItem{Kind: "sidecar_swarm_verify", Name: targetSwarm, Verified: true, Detail: fmt.Sprintf("sidecar verified %d proofs", sidecarResp.TotalChecked)})
			}
		}
	}

	if payload.SubmitReview && client != nil && taskName != "" {
		assessment := formatProofAssessment(result)
		args := map[string]any{
			"task_name":  taskName,
			"dissent":    !result.AllVerified,
			"assessment": assessment,
		}
		if swarmID != "" {
			args["swarm_id"] = swarmID
		}
		if req.Park {
			args["park"] = true
		}
		if _, err := client.CallMCP(ctx, "nex_witness_review", args); err != nil {
			return TurnResponse{Action: "review_failed", Summary: "proofs checked but nex_witness_review failed", Data: result, MCPCalls: mcpCalls + 1}, err
		}
		mcpCalls++
		result.ReviewSubmitted = true
	}

	if payload.PostFinding && client != nil && swarmID != "" {
		kind := "finding"
		if !result.AllVerified {
			kind = "hazard"
		}
		_, err := client.CallMCP(ctx, "nex_blackboard_put", map[string]any{
			"swarm_id": swarmID,
			"kind":     kind,
			"domain":   "proof_verification",
			"title":    fmt.Sprintf("Offline proof verification (%d/%d verified)", result.VerifiedCount, result.TotalChecked),
			"body":     formatProofAssessment(result),
		})
		if err == nil {
			mcpCalls++
			result.FindingPosted = true
		}
	}

	action := "verified"
	if !result.AllVerified {
		action = "verification_failed"
	}
	summary := fmt.Sprintf("crypto-proof-verifier: %d/%d proofs verified (all_verified=%v)",
		result.VerifiedCount, result.TotalChecked, result.AllVerified)
	return TurnResponse{
		Action:   action,
		Summary:  summary,
		Data:     result,
		MCPCalls: mcpCalls,
	}, nil
}

const (
	verifierProofCacheMaxEntries = 2048
	verifierProofCacheMaxBytes   = 32 << 20
)

type verifierCacheItem struct {
	key  string
	val  any
	cost int64
}

type verifierProofCache struct {
	mu         sync.Mutex
	maxEntries int
	maxBytes   int64
	curBytes   int64
	ll         *list.List
	items      map[string]*list.Element
}

var defaultVerifierProofCache = &verifierProofCache{
	maxEntries: verifierProofCacheMaxEntries,
	maxBytes:   verifierProofCacheMaxBytes,
	ll:         list.New(),
	items:      make(map[string]*list.Element, 256),
}

func (c *verifierProofCache) get(key string) (any, bool) {
	if c == nil || key == "" {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.items[key]; ok {
		c.ll.MoveToFront(elem)
		return elem.Value.(*verifierCacheItem).val, true
	}
	return nil, false
}

func (c *verifierProofCache) put(key string, val any, cost int64) {
	if c == nil || key == "" {
		return
	}
	if cost <= 0 {
		cost = 64
	}
	if cost > c.maxBytes/4 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.items[key]; ok {
		it := elem.Value.(*verifierCacheItem)
		c.curBytes -= it.cost
		it.val = val
		it.cost = cost
		c.curBytes += cost
		c.ll.MoveToFront(elem)
	} else {
		elem := c.ll.PushFront(&verifierCacheItem{key: key, val: val, cost: cost})
		c.items[key] = elem
		c.curBytes += cost
	}
	for (c.maxEntries > 0 && len(c.items) > c.maxEntries) || (c.maxBytes > 0 && c.curBytes > c.maxBytes) {
		back := c.ll.Back()
		if back == nil {
			break
		}
		it := back.Value.(*verifierCacheItem)
		c.ll.Remove(back)
		delete(c.items, it.key)
		c.curBytes -= it.cost
	}
}

func verifierCacheKey(domain string, parts ...[]byte) string {
	h := sha256.New()
	var lenBuf [8]byte
	writePart := func(p []byte) {
		binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(p)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write(p)
	}
	writePart([]byte(domain))
	for _, p := range parts {
		writePart(p)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func verifierCanonicalDigest(v any) (string, int64, bool) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", 0, false
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), int64(len(raw)), true
}

func runParallelJobs(n, workers int, fn func(int)) {
	if n <= 0 {
		return
	}
	if n == 1 || workers <= 1 {
		for i := range n {
			fn(i)
		}
		return
	}
	if workers > n {
		workers = n
	}
	if workers > 64 {
		workers = 64
	}
	var next atomic.Int64
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1) - 1)
				if i >= n {
					return
				}
				fn(i)
			}
		}()
	}
	wg.Wait()
}

func formatProofAssessment(res ProofVerifierResult) string {
	var b strings.Builder
	verdict := "APPROVE"
	if !res.AllVerified {
		verdict = "DISSENT"
	}
	fmt.Fprintf(&b, "%s (crypto-proof-verifier): %d/%d cryptographic proofs verified offline.", verdict, res.VerifiedCount, res.TotalChecked)
	for _, it := range res.Items {
		if it.Verified {
			fmt.Fprintf(&b, "\n- [PASS] %s/%s: %s", it.Kind, it.Name, it.Detail)
		} else {
			fmt.Fprintf(&b, "\n- [FAIL] %s/%s: %s", it.Kind, it.Name, it.Error)
		}
	}
	return truncateString(b.String(), maxAssessmentOutBytes)
}
