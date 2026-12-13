package execagents

import (
	"bytes"
	"compress/gzip"
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	childRollupDomain            = "nectere/rollup/v1"
	sealedRationaleHashDomain    = "nectere/sealed-rationale/v1"
	maxRollupV1Members           = 1000
	maxRollupV1JSONBytes         = 64 << 10 // 64 KiB inline v1 cap
	maxRollupV2DecompressedBytes = 4 << 20  // 4 MiB zip-bomb guard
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

// ComputeSealedRationaleHash matches swarm.ComputeSealedRationaleHash identically.
func ComputeSealedRationaleHash(salt32Hex, text string) string {
	return nex.Hash(struct {
		Domain string `json:"domain"`
		Salt   string `json:"salt"`
		Text   string `json:"text"`
	}{
		Domain: sealedRationaleHashDomain,
		Salt:   salt32Hex,
		Text:   text,
	})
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

// VerifyTaskHandoffInputs verifies a batch of Nexum TaskHandoffs in parallel via
// nex.VerifyTaskHandoffs (cached per handoff SHA-256 + expected IDs), falling back
// to parallel per-item diagnostics on any failure.
func VerifyTaskHandoffInputs(inputs []TaskHandoffVerifyInput, workers int) []ProofCheckItem {
	n := len(inputs)
	if n == 0 {
		return nil
	}
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	if workers > 64 {
		workers = 64
	}
	if workers < 1 {
		workers = 1
	}

	keys := make([]string, n)
	sizes := make([]int64, n)
	runParallelJobs(n, workers, func(i int) {
		if d, sz, ok := verifierCanonicalDigest(inputs[i].Handoff); ok {
			keys[i] = verifierCacheKey("pv_task_handoff/v1", []byte(d), []byte(inputs[i].ExpectedTaskID), []byte(inputs[i].ExpectedResultHash))
			sizes[i] = sz
		}
	})

	results := make([]nex.TaskResult, n)
	var missIdx []int
	for i := range n {
		if keys[i] != "" {
			if raw, ok := defaultVerifierProofCache.get(keys[i]); ok {
				if cachedRes, ok := raw.(nex.TaskResult); ok {
					cachedRes.Artifacts = slices.Clone(cachedRes.Artifacts)
					results[i] = cachedRes
					continue
				}
			}
		}
		missIdx = append(missIdx, i)
	}

	missErrs := make(map[int]error)
	if len(missIdx) > 0 {
		missH := make([]nex.TaskHandoff, len(missIdx))
		missIDs := make([]string, len(missIdx))
		missHashes := make([]string, len(missIdx))
		for j, idx := range missIdx {
			missH[j] = inputs[idx].Handoff
			missIDs[j] = inputs[idx].ExpectedTaskID
			missHashes[j] = inputs[idx].ExpectedResultHash
		}
		batchResults, batchErr := nex.VerifyTaskHandoffs(missH, missIDs, missHashes, workers)
		if batchErr == nil {
			for j, idx := range missIdx {
				results[idx] = batchResults[j]
				if keys[idx] != "" {
					stored := batchResults[j]
					stored.Artifacts = slices.Clone(stored.Artifacts)
					defaultVerifierProofCache.put(keys[idx], stored, sizes[idx]+256)
				}
			}
		} else {
			perErrs := make([]error, len(missIdx))
			perRes := make([]nex.TaskResult, len(missIdx))
			runParallelJobs(len(missIdx), workers, func(j int) {
				res, err := nex.VerifyTaskHandoff(missH[j], missIDs[j], missHashes[j])
				if err != nil {
					perErrs[j] = err
					return
				}
				perRes[j] = res
			})
			for j, idx := range missIdx {
				if perErrs[j] != nil {
					missErrs[idx] = perErrs[j]
					continue
				}
				results[idx] = perRes[j]
				if keys[idx] != "" {
					stored := perRes[j]
					stored.Artifacts = slices.Clone(stored.Artifacts)
					defaultVerifierProofCache.put(keys[idx], stored, sizes[idx]+256)
				}
			}
		}
	}

	out := make([]ProofCheckItem, n)
	runParallelJobs(n, workers, func(i int) {
		in := inputs[i]
		name := firstNonEmpty(in.Name, in.ExpectedTaskID, fmt.Sprintf("handoff_%d", i+1))
		item := ProofCheckItem{Kind: "task_handoff", Name: name}
		if err := missErrs[i]; err != nil {
			item.Error = err.Error()
			out[i] = item
			return
		}
		res := results[i]
		if err := verifyOptionalArtifactBytes(res.Artifacts, in.ArtifactBytesBase64); err != nil {
			item.Error = err.Error()
			out[i] = item
			return
		}
		item.Verified = true
		item.Detail = fmt.Sprintf("outcome=%s artifacts=%d", res.Outcome, len(res.Artifacts))
		out[i] = item
	})
	return out
}

func verifyOptionalArtifactBytes(artifacts []nex.TaskArtifact, supplied map[string]string) error {
	if len(supplied) == 0 {
		return nil
	}
	bySlot := make(map[string]string, len(artifacts))
	byDigest := make(map[string]bool, len(artifacts))
	for _, a := range artifacts {
		bySlot[a.Slot] = a.Digest
		byDigest[a.Digest] = true
	}
	for key, b64 := range supplied {
		raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(b64))
		if err != nil {
			return fmt.Errorf("artifact %q invalid base64: %w", key, err)
		}
		sum := sha256.Sum256(raw)
		gotDigest := hex.EncodeToString(sum[:])
		if wantDigest, ok := bySlot[key]; ok {
			if gotDigest != wantDigest {
				return fmt.Errorf("artifact slot %q sha256 mismatch: got %s want %s", key, gotDigest, wantDigest)
			}
			continue
		}
		if byDigest[key] {
			if gotDigest != key {
				return fmt.Errorf("artifact digest %s mismatch: got %s", key, gotDigest)
			}
			continue
		}
		return fmt.Errorf("artifact %q not referenced in verified TaskResult", key)
	}
	return nil
}

// VerifyAccordBundleInput verifies one Nexum AccordBundle offline via nex.VerifyAccordBundle.
func VerifyAccordBundleInput(name string, in AccordBundleVerifyInput) ProofCheckItem {
	item := ProofCheckItem{Kind: "accord_bundle", Name: name}
	var phase nex.AccordPhase
	var verified bool
	var cacheKey string
	var cacheCost int64
	if d, sz, ok := verifierCanonicalDigest(in.Bundle); ok {
		cacheKey = verifierCacheKey("pv_accord_bundle/v1", []byte(d), []byte(in.ExpectedAccordID), []byte(in.ExpectedHead))
		cacheCost = sz + 256
		if raw, hit := defaultVerifierProofCache.get(cacheKey); hit {
			if p, ok := raw.(nex.AccordPhase); ok {
				phase = p
				verified = true
			}
		}
	}
	if !verified {
		view, err := nex.VerifyAccordBundle(in.Bundle, in.ExpectedAccordID, in.ExpectedHead)
		if err != nil {
			item.Error = err.Error()
			return item
		}
		phase = view.Phase
		if cacheKey != "" {
			defaultVerifierProofCache.put(cacheKey, phase, cacheCost)
		}
	}
	if wantPolicy := strings.TrimSpace(in.ExpectedPolicyHash); wantPolicy != "" && in.Bundle.Spec.PolicyHash != wantPolicy {
		item.Error = fmt.Sprintf("policy_hash mismatch: got %s want %s", in.Bundle.Spec.PolicyHash, wantPolicy)
		return item
	}
	item.Verified = true
	item.Detail = fmt.Sprintf("phase=%s sealed=%v", phase, in.Bundle.Spec.Rules.BallotPrivacy == nex.BallotPrivacySealedPaillier)
	return item
}

// VerifyChildRollupInput verifies a ChildSwarmProofRollup offline (v1 inline or
// v2 gzip+json artifact, sorted unique descendant worker pub IDs, digest parity,
// Ed25519 signature over "nectere/rollup/v1", and optional cross-tree witness disjointness).
func VerifyChildRollupInput(name string, in ChildRollupVerifyInput) ProofCheckItem {
	item := ProofCheckItem{Kind: "child_rollup", Name: name}
	r := in.Rollup
	if strings.TrimSpace(r.ChildSwarmID) == "" || strings.TrimSpace(r.ChildGoalID) == "" ||
		strings.TrimSpace(r.ChildPlanHead) == "" || strings.TrimSpace(r.SignatureHex) == "" {
		item.Error = "child rollup missing required fields"
		return item
	}
	if err := in.ChildCoordinatorPub.Validate(); err != nil {
		item.Error = fmt.Sprintf("invalid child coordinator public key: %v", err)
		return item
	}

	var pubs []string
	switch r.Version {
	case 1:
		if r.DescendantWorkersArtifactSHA256 != "" || r.DescendantWorkersEncoding != "" {
			item.Error = "child rollup v1 must not carry v2 artifact pointer fields"
			return item
		}
		if len(r.DescendantWorkerPubIDs) > maxRollupV1Members {
			item.Error = fmt.Sprintf("child rollup v1 descendant_worker_pub_ids (%d) exceeds cap (%d)", len(r.DescendantWorkerPubIDs), maxRollupV1Members)
			return item
		}
		rawPubs, err := json.Marshal(r.DescendantWorkerPubIDs)
		if err != nil || len(rawPubs) > maxRollupV1JSONBytes {
			item.Error = fmt.Sprintf("child rollup v1 descendant_worker_pub_ids exceeds 64 KiB cap (%d bytes)", len(rawPubs))
			return item
		}
		pubs = r.DescendantWorkerPubIDs

	case 2:
		if r.DescendantWorkersEncoding != "gzip+json" || strings.TrimSpace(r.DescendantWorkersArtifactSHA256) == "" {
			item.Error = "child rollup v2 requires gzip+json encoding and descendant_workers_artifact_sha256"
			return item
		}
		rawGzip, err := base64.StdEncoding.DecodeString(strings.TrimSpace(in.DescendantWorkersArtifactGzipB64))
		if err != nil || len(rawGzip) == 0 {
			item.Error = "child rollup v2 missing or invalid descendant_workers_artifact_gzip_base64"
			return item
		}
		sum := sha256.Sum256(rawGzip)
		gotSHA := hex.EncodeToString(sum[:])
		if gotSHA != strings.ToLower(strings.TrimSpace(r.DescendantWorkersArtifactSHA256)) {
			item.Error = fmt.Sprintf("child rollup v2 artifact sha256 mismatch: got %s want %s", gotSHA, r.DescendantWorkersArtifactSHA256)
			return item
		}
		gz, err := gzip.NewReader(bytes.NewReader(rawGzip))
		if err != nil {
			item.Error = fmt.Sprintf("child rollup v2 invalid gzip: %v", err)
			return item
		}
		lr := &io.LimitedReader{R: gz, N: maxRollupV2DecompressedBytes + 1}
		decErr := json.NewDecoder(lr).Decode(&pubs)
		var drainErr error
		if decErr == nil {
			_, drainErr = io.Copy(io.Discard, lr)
		}
		_ = gz.Close()
		if lr.N <= 0 {
			item.Error = fmt.Sprintf("child rollup v2 exceeds decompressed cap (%d bytes)", maxRollupV2DecompressedBytes)
			return item
		}
		if decErr != nil {
			item.Error = fmt.Sprintf("child rollup v2 invalid pub IDs JSON: %v", decErr)
			return item
		}
		if drainErr != nil {
			item.Error = fmt.Sprintf("child rollup v2 decompress error: %v", drainErr)
			return item
		}

	default:
		item.Error = fmt.Sprintf("unsupported child rollup version %d", r.Version)
		return item
	}

	if !slices.IsSorted(pubs) {
		item.Error = "child rollup descendant_worker_pub_ids must be sorted"
		return item
	}
	for i := 1; i < len(pubs); i++ {
		if pubs[i] == pubs[i-1] {
			item.Error = "child rollup descendant_worker_pub_ids contains duplicate entry"
			return item
		}
	}
	if r.DescendantWorkerCount != len(pubs) {
		item.Error = fmt.Sprintf("descendant_worker_count %d != len(pub_ids) %d", r.DescendantWorkerCount, len(pubs))
		return item
	}
	digestInput := pubs
	if digestInput == nil {
		digestInput = []string{}
	}
	wantDigest := nex.Hash(digestInput)
	if r.DescendantWorkersDigest != wantDigest {
		item.Error = fmt.Sprintf("descendant_workers_digest mismatch: got %s want %s", r.DescendantWorkersDigest, wantDigest)
		return item
	}

	sigBytes, err := hex.DecodeString(r.SignatureHex)
	if err != nil {
		item.Error = fmt.Sprintf("invalid signature hex: %v", err)
		return item
	}
	pre := r
	pre.SignatureHex = ""
	if err := nex.Verify(in.ChildCoordinatorPub, childRollupDomain, pre, sigBytes); err != nil {
		item.Error = fmt.Sprintf("Ed25519 signature verification failed: %v", err)
		return item
	}

	// Cross-tree witness independence check when ancestor witnesses are supplied.
	if len(in.AncestorWitnessPubIDs) > 0 {
		anc := make(map[string]bool, len(in.AncestorWitnessPubIDs))
		for _, p := range in.AncestorWitnessPubIDs {
			anc[strings.TrimSpace(p)] = true
		}
		for _, wp := range pubs {
			if anc[wp] {
				item.Error = fmt.Sprintf("cross-tree SoD violation: descendant worker %s is also an ancestor witness", wp)
				return item
			}
		}
	}

	item.Verified = true
	item.Detail = fmt.Sprintf("v%d child=%s workers=%d handoffs=%d", r.Version, r.ChildSwarmID, len(pubs), len(r.DirectLeafHandoffs))
	return item
}

// VerifyReleasedRationalesInput checks salted rationale commitment integrity
// and sealed-ballot anonymity invariants offline.
func VerifyReleasedRationalesInput(name string, in ReleasedRationalesVerifyInput) ProofCheckItem {
	item := ProofCheckItem{Kind: "released_rationales", Name: name}
	if len(in.Rationales) > 0 && in.ParticipatingCount < 2 {
		item.Error = fmt.Sprintf("anonymity violation: released %d rationales with participating_count=%d (<2)", len(in.Rationales), in.ParticipatingCount)
		return item
	}

	committed := make(map[string]int, len(in.CommittedHashes))
	for _, h := range in.CommittedHashes {
		if t := strings.TrimSpace(h); t != "" {
			committed[t]++
		}
	}

	for idx, r := range in.Rationales {
		if !r.Verified {
			item.Error = fmt.Sprintf("rationale[%d] marked verified=false", idx)
			return item
		}
		if !in.RevealRationaleAuthors {
			// Anonymous release invariant: author, rationale_hash, and salt MUST all be omitted.
			if strings.TrimSpace(r.Author) != "" || strings.TrimSpace(r.RationaleHash) != "" || strings.TrimSpace(r.Salt) != "" {
				item.Error = fmt.Sprintf("rationale[%d] leaks identity/salt metadata while reveal_rationale_authors=false", idx)
				return item
			}
			continue
		}
		// Revealed mode: verify 32-byte salt + domain-separated salted hash commitment.
		if strings.TrimSpace(r.Salt) == "" || strings.TrimSpace(r.RationaleHash) == "" {
			item.Error = fmt.Sprintf("rationale[%d] missing salt or rationale_hash", idx)
			return item
		}
		gotHash := ComputeSealedRationaleHash(r.Salt, r.Text)
		if gotHash != r.RationaleHash {
			item.Error = fmt.Sprintf("rationale[%d] salted hash mismatch: got %s want %s", idx, gotHash, r.RationaleHash)
			return item
		}
		// Reject unsalted preimage hashes if salt wasn't actually mixed.
		if r.RationaleHash == nex.Hash(r.Text) {
			item.Error = fmt.Sprintf("rationale[%d] uses unsalted rationale hash", idx)
			return item
		}
		if len(committed) > 0 {
			if committed[r.RationaleHash] <= 0 {
				item.Error = fmt.Sprintf("rationale[%d] hash %s not found in committed sealed ballots (or duplicate)", idx, r.RationaleHash)
				return item
			}
			committed[r.RationaleHash]--
		}
	}

	item.Verified = true
	item.Detail = fmt.Sprintf("verified=%d reveal_authors=%v", len(in.Rationales), in.RevealRationaleAuthors)
	return item
}

func resolveVerifierAuthoritySet(set *nex.AuthoritySet, members []nex.AuthorityMember) (nex.AuthoritySet, error) {
	if set != nil && len(set.Members) > 0 {
		out, err := nex.NewAuthoritySet(set.Members)
		if err != nil {
			return nex.AuthoritySet{}, err
		}
		return out, nil
	}
	if len(members) > 0 {
		out, err := nex.NewAuthoritySet(members)
		if err != nil {
			return nex.AuthoritySet{}, err
		}
		return out, nil
	}
	return nex.AuthoritySet{}, errors.New("missing authority_set / authority_members for anchored or epoch verification")
}

// VerifyCausalSoDInput checks a Nexum v3 CausalSoDProofBundle offline (zero private keys).
func VerifyCausalSoDInput(name string, in CausalSoDVerifyInput) ProofCheckItem {
	item := ProofCheckItem{Kind: "causal_sod", Name: name}
	if len(in.Bundle.Actors) == 0 && len(in.Bundle.Stages) == 0 {
		item.Error = "empty causal SoD proof bundle: missing actors and stages"
		return item
	}
	if in.MinActors > 0 && len(in.Bundle.Actors) < in.MinActors {
		item.Error = fmt.Sprintf("actor count %d < min_actors %d", len(in.Bundle.Actors), in.MinActors)
		return item
	}
	if in.MinStages > 0 && len(in.Bundle.Stages) < in.MinStages {
		item.Error = fmt.Sprintf("stage count %d < min_stages %d", len(in.Bundle.Stages), in.MinStages)
		return item
	}
	var cacheKey string
	var cacheCost int64
	cached := false
	if d, sz, ok := verifierCanonicalDigest(in.Bundle); ok {
		cacheKey = verifierCacheKey("pv_causal_sod/v1", []byte(d))
		cacheCost = sz + 128
		_, cached = defaultVerifierProofCache.get(cacheKey)
	}
	if !cached {
		if err := nex.VerifyCausalSoDProof(in.Bundle); err != nil {
			item.Error = err.Error()
			return item
		}
		if cacheKey != "" {
			defaultVerifierProofCache.put(cacheKey, struct{}{}, cacheCost)
		}
	}
	item.Verified = true
	item.Detail = fmt.Sprintf("actors=%d stages=%d edges=%d", len(in.Bundle.Actors), len(in.Bundle.Stages), len(in.Bundle.Edges))
	return item
}

func verifyTwoPhaseCommonPins(
	spec nex.TwoPhaseSealedAccordSpec,
	freeze *nex.FreezeOptionsCommitment,
	expectedAccordID, expectedSpecDigest, expectedFreezeDigest string,
) (string, error) {
	if expectedAccordID != "" && spec.AccordID != expectedAccordID {
		return "", fmt.Errorf("accord_id mismatch: got %q want %q", spec.AccordID, expectedAccordID)
	}
	sd, err := spec.SpecDigest()
	if err != nil {
		return "", fmt.Errorf("compute spec_digest: %w", err)
	}
	specDigestHex := hex.EncodeToString(sd[:])
	if expectedSpecDigest != "" && specDigestHex != expectedSpecDigest {
		return "", fmt.Errorf("spec_digest mismatch: got %s want %s", specDigestHex, expectedSpecDigest)
	}
	if expectedFreezeDigest != "" {
		if freeze == nil {
			return "", errors.New("missing freeze commitment for expected_freeze_commitment_digest")
		}
		if freeze.CommitmentDigest != expectedFreezeDigest {
			return "", fmt.Errorf("freeze_commitment_digest mismatch: got %s want %s", freeze.CommitmentDigest, expectedFreezeDigest)
		}
	}
	return specDigestHex, nil
}

// VerifyTwoPhaseSealedAccordInput checks a Nexum v3 TwoPhaseSealedAccordBundle offline.
func VerifyTwoPhaseSealedAccordInput(name string, in TwoPhaseSealedAccordVerifyInput) ProofCheckItem {
	item := ProofCheckItem{Kind: "two_phase_sealed_accord", Name: name}
	var cacheKey string
	var cacheCost int64
	cached := false
	if d, sz, ok := verifierCanonicalDigest(in.Bundle); ok {
		cacheKey = verifierCacheKey("pv_v3_two_phase_sealed/v1", []byte(d), []byte(in.Bundle.Spec.AccordID))
		cacheCost = sz + 128
		_, cached = defaultVerifierProofCache.get(cacheKey)
	}
	if !cached {
		if err := nex.VerifyTwoPhaseSealedAccord(in.Bundle); err != nil {
			item.Error = err.Error()
			return item
		}
		if cacheKey != "" {
			defaultVerifierProofCache.put(cacheKey, struct{}{}, cacheCost)
		}
	}
	if _, err := verifyTwoPhaseCommonPins(
		in.Bundle.Spec,
		in.Bundle.Freeze,
		in.ExpectedAccordID,
		in.ExpectedSpecDigest,
		in.ExpectedFreezeCommitmentDigest,
	); err != nil {
		item.Error = err.Error()
		return item
	}
	if in.RequireTallied && in.Bundle.Tally == nil {
		item.Error = "missing tally while require_tallied=true"
		return item
	}
	if in.ExpectedWinningOptionID != "" {
		if in.Bundle.Tally == nil {
			item.Error = "missing tally for expected_winning_option_id"
			return item
		}
		if in.Bundle.Tally.WinningOptionID != in.ExpectedWinningOptionID {
			item.Error = fmt.Sprintf("winning_option_id mismatch: got %q want %q", in.Bundle.Tally.WinningOptionID, in.ExpectedWinningOptionID)
			return item
		}
	}
	winner := ""
	if in.Bundle.Tally != nil {
		winner = in.Bundle.Tally.WinningOptionID
	}
	item.Verified = true
	item.Detail = fmt.Sprintf("accord_id=%s proposals=%d ballots=%d winner=%q tallied=%v",
		in.Bundle.Spec.AccordID, len(in.Bundle.Proposals), len(in.Bundle.Ballots), winner, in.Bundle.Tally != nil)
	return item
}

// VerifyTwoPhaseThresholdAccordInput checks a Nexum v3 TwoPhaseThresholdAccordBundle
// (and optional CertifiedCheckpoint anchor) offline.
func VerifyTwoPhaseThresholdAccordInput(name string, in TwoPhaseThresholdAccordVerifyInput) ProofCheckItem {
	item := ProofCheckItem{Kind: "two_phase_threshold_accord", Name: name}
	if in.AnchoredCheckpoint != nil {
		authSet, err := resolveVerifierAuthoritySet(in.AuthoritySet, in.AuthorityMembers)
		if err != nil {
			item.Error = err.Error()
			return item
		}
		var cacheKey string
		var cacheCost int64
		cached := false
		d1, s1, ok1 := verifierCanonicalDigest(authSet)
		d2, s2, ok2 := verifierCanonicalDigest(in.Bundle)
		d3, s3, ok3 := verifierCanonicalDigest(in.AnchoredCheckpoint)
		if ok1 && ok2 && ok3 {
			cacheKey = verifierCacheKey("pv_v3_anchored_threshold/v1",
				[]byte(d1), []byte(d2), []byte(d3),
				[]byte(in.AnchoredCheckpoint.Commit.ClusterID),
				[]byte(fmt.Sprintf("%d:%s", in.AnchoredCheckpoint.Commit.Height, in.AnchoredCheckpoint.Commit.StateRoot)),
			)
			cacheCost = s1 + s2 + s3 + 128
			_, cached = defaultVerifierProofCache.get(cacheKey)
		}
		if !cached {
			if err := nex.VerifyAnchoredTwoPhaseThresholdAccord(authSet, in.Bundle, *in.AnchoredCheckpoint); err != nil {
				item.Error = err.Error()
				return item
			}
			if cacheKey != "" {
				defaultVerifierProofCache.put(cacheKey, struct{}{}, cacheCost)
			}
		}
	} else {
		var cacheKey string
		var cacheCost int64
		cached := false
		if d, sz, ok := verifierCanonicalDigest(in.Bundle); ok {
			cacheKey = verifierCacheKey("pv_v3_threshold/v1", []byte(d), []byte(in.Bundle.Accord.Spec.AccordID))
			cacheCost = sz + 128
			_, cached = defaultVerifierProofCache.get(cacheKey)
		}
		if !cached {
			if err := nex.VerifyTwoPhaseThresholdAccord(in.Bundle); err != nil {
				item.Error = err.Error()
				return item
			}
			if cacheKey != "" {
				defaultVerifierProofCache.put(cacheKey, struct{}{}, cacheCost)
			}
		}
	}
	if _, err := verifyTwoPhaseCommonPins(
		in.Bundle.Accord.Spec,
		in.Bundle.Accord.Freeze,
		in.ExpectedAccordID,
		in.ExpectedSpecDigest,
		in.ExpectedFreezeCommitmentDigest,
	); err != nil {
		item.Error = err.Error()
		return item
	}
	tt := in.Bundle.ThresholdTally
	if tt == nil {
		item.Error = "missing threshold_tally"
		return item
	}
	if in.ExpectedWinningOptionID != "" && tt.WinningOptionID != in.ExpectedWinningOptionID {
		item.Error = fmt.Sprintf("winning_option_id mismatch: got %q want %q", tt.WinningOptionID, in.ExpectedWinningOptionID)
		return item
	}
	if in.ExpectedTallyDigest != "" && tt.TallyDigest != in.ExpectedTallyDigest {
		item.Error = fmt.Sprintf("tally_digest mismatch: got %s want %s", tt.TallyDigest, in.ExpectedTallyDigest)
		return item
	}
	item.Verified = true
	item.Detail = fmt.Sprintf("accord_id=%s partials=%d winner=%q anchored=%v",
		in.Bundle.Accord.Spec.AccordID, len(tt.PartialDecryptions), tt.WinningOptionID, in.AnchoredCheckpoint != nil)
	return item
}

// VerifyStreamingWorkReportInput checks a Nexum v3 StreamingWorkReport offline.
func VerifyStreamingWorkReportInput(name string, in StreamingWorkReportVerifyInput) ProofCheckItem {
	item := ProofCheckItem{Kind: "streaming_work_report", Name: name}
	if in.Report == nil {
		item.Error = "nil streaming work report"
		return item
	}
	if err := in.WorkerPub.Validate(); err != nil {
		item.Error = fmt.Sprintf("invalid worker_pub: %v", err)
		return item
	}
	if in.ExpectedTaskID != "" && in.Report.TaskID != in.ExpectedTaskID {
		item.Error = fmt.Sprintf("task_id mismatch: got %q want %q", in.Report.TaskID, in.ExpectedTaskID)
		return item
	}
	if in.ExpectedGeneration > 0 && in.Report.Generation != in.ExpectedGeneration {
		item.Error = fmt.Sprintf("generation mismatch: got %d want %d", in.Report.Generation, in.ExpectedGeneration)
		return item
	}
	if in.ExpectedSealedRoot != "" && in.Report.SealedRootDigest != in.ExpectedSealedRoot {
		item.Error = fmt.Sprintf("sealed_root_digest mismatch: got %s want %s", in.Report.SealedRootDigest, in.ExpectedSealedRoot)
		return item
	}
	if in.MinCheckpoints > 0 && len(in.Report.Checkpoints) < in.MinCheckpoints {
		item.Error = fmt.Sprintf("checkpoint count %d < min_checkpoints %d", len(in.Report.Checkpoints), in.MinCheckpoints)
		return item
	}

	var authSet nex.AuthoritySet
	if in.AnchoredCheckpoint != nil {
		var err error
		authSet, err = resolveVerifierAuthoritySet(in.AuthoritySet, in.AuthorityMembers)
		if err != nil {
			item.Error = err.Error()
			return item
		}
	}
	var cacheKey string
	var cacheCost int64
	cached := false
	if dRep, s1, ok1 := verifierCanonicalDigest(in.Report); ok1 {
		var dAuth, dCP string
		var s2, s3 int64
		okAnch := true
		if in.AnchoredCheckpoint != nil {
			dAuth, s2, okAnch = verifierCanonicalDigest(authSet)
			if okAnch {
				dCP, s3, okAnch = verifierCanonicalDigest(in.AnchoredCheckpoint)
			}
		}
		if okAnch {
			strictB := byte('0')
			if in.Strict {
				strictB = '1'
			}
			var genBuf [8]byte
			binary.LittleEndian.PutUint64(genBuf[:], in.Report.Generation)
			cacheKey = verifierCacheKey("pv_streaming_report/v1",
				[]byte(in.Report.SealedRootDigest),
				in.Report.SealSignature,
				[]byte(in.Report.TaskID),
				genBuf[:],
				[]byte(in.WorkerPub.ID()),
				[]byte{strictB},
				[]byte(dRep),
				[]byte(dAuth),
				[]byte(dCP),
			)
			cacheCost = s1 + s2 + s3 + 128
			_, cached = defaultVerifierProofCache.get(cacheKey)
		}
	}
	if !cached {
		if in.AnchoredCheckpoint != nil {
			if err := nex.VerifyAnchoredStreamingWorkReport(authSet, in.WorkerPub, in.Report, *in.AnchoredCheckpoint); err != nil {
				item.Error = err.Error()
				return item
			}
		} else if in.Strict {
			if err := nex.VerifyStreamingWorkReportStrict(in.WorkerPub, in.Report); err != nil {
				item.Error = err.Error()
				return item
			}
		} else {
			if err := nex.VerifyStreamingWorkReport(in.WorkerPub, in.Report); err != nil {
				item.Error = err.Error()
				return item
			}
		}
		if cacheKey != "" {
			defaultVerifierProofCache.put(cacheKey, struct{}{}, cacheCost)
		}
	}

	if len(in.ChunkBytesBase64) > 0 {
		bySeq := make(map[uint64]nex.WorkCheckpoint, len(in.Report.Checkpoints))
		for _, cp := range in.Report.Checkpoints {
			bySeq[cp.Seq] = cp
		}
		for seq, b64 := range in.ChunkBytesBase64 {
			cp, ok := bySeq[seq]
			if !ok {
				item.Error = fmt.Sprintf("chunk seq %d missing from streaming report", seq)
				return item
			}
			raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(b64))
			if err != nil {
				item.Error = fmt.Sprintf("chunk seq %d invalid base64: %v", seq, err)
				return item
			}
			sum := sha256.Sum256(raw)
			gotDigest := hex.EncodeToString(sum[:])
			if gotDigest != cp.ChunkSHA256 {
				item.Error = fmt.Sprintf("chunk seq %d sha256 mismatch: got %s want %s", seq, gotDigest, cp.ChunkSHA256)
				return item
			}
		}
	}

	item.Verified = true
	item.Detail = fmt.Sprintf("task_id=%s gen=%d checkpoints=%d sealed=%v strict=%v anchored=%v",
		in.Report.TaskID, in.Report.Generation, len(in.Report.Checkpoints), in.Report.Sealed, in.Strict || in.AnchoredCheckpoint != nil, in.AnchoredCheckpoint != nil)
	return item
}

// VerifyProtocolV3TranscriptInput checks a Nexum v3 ProtocolV3Transcript offline,
// optionally binding a CausalSoDProofBundle through CausalSoDGraph + CausalSoDValidator
// and/or verifying an AuthoritySet CertifiedCheckpoint anchor.
func VerifyProtocolV3TranscriptInput(name string, in ProtocolV3TranscriptVerifyInput) ProofCheckItem {
	item := ProofCheckItem{Kind: "protocol_v3_transcript", Name: name}
	spec := in.Spec
	if in.ExpectedProtocolID != "" {
		if spec.ProtocolID != in.ExpectedProtocolID || in.Transcript.ProtocolID != in.ExpectedProtocolID {
			item.Error = fmt.Sprintf("protocol_id mismatch: spec=%q transcript=%q want=%q", spec.ProtocolID, in.Transcript.ProtocolID, in.ExpectedProtocolID)
			return item
		}
	}

	hasCausalSoD := false
	if in.CausalSoD != nil {
		if len(in.CausalSoD.Actors) == 0 && len(in.CausalSoD.Stages) == 0 {
			item.Error = "empty causal_sod bundle on protocol_v3_transcript"
			return item
		}
		graph, err := nex.NewCausalSoDGraph(in.CausalSoD.Actors, in.CausalSoD.Stages, in.CausalSoD.Edges, in.CausalSoD.Policy)
		if err != nil {
			item.Error = fmt.Sprintf("construct CausalSoDGraph: %v", err)
			return item
		}
		spec.SoDValidator = nex.NewCausalSoDValidator(graph)
		hasCausalSoD = true
	} else if _, ok := spec.SoDValidator.(*nex.CausalSoDValidator); ok {
		hasCausalSoD = true
	}

	var authSet nex.AuthoritySet
	if in.AnchoredCheckpoint != nil {
		var err error
		authSet, err = resolveVerifierAuthoritySet(in.AuthoritySet, in.AuthorityMembers)
		if err != nil {
			item.Error = err.Error()
			return item
		}
	}
	var cacheKey string
	var cacheCost int64
	cached := false
	sodBundle := in.CausalSoD
	okValidator := true
	if sodBundle == nil && spec.SoDValidator != nil {
		if cv, ok := spec.SoDValidator.(*nex.CausalSoDValidator); ok && cv != nil && cv.Graph() != nil {
			if exported, expErr := cv.Graph().ExportProofBundle(); expErr == nil {
				sodBundle = &exported
			} else {
				okValidator = false
			}
		} else {
			okValidator = false
		}
	}
	if okValidator {
		dSpec, s1, ok1 := verifierCanonicalDigest(spec)
		dTr, s2, ok2 := verifierCanonicalDigest(in.Transcript)
		dSoD, s3, ok3 := verifierCanonicalDigest(sodBundle)
		if ok1 && ok2 && ok3 {
			var dAuth, dCP string
			var s4, s5 int64
			okAnch := true
			if in.AnchoredCheckpoint != nil {
				dAuth, s4, okAnch = verifierCanonicalDigest(authSet)
				if okAnch {
					dCP, s5, okAnch = verifierCanonicalDigest(in.AnchoredCheckpoint)
				}
			}
			if okAnch {
				cacheKey = verifierCacheKey("pv_protocol_v3_transcript/v1",
					[]byte(spec.ProtocolID),
					[]byte(in.Transcript.ProtocolID),
					[]byte(dSpec),
					[]byte(dTr),
					[]byte(dSoD),
					[]byte(dAuth),
					[]byte(dCP),
				)
				cacheCost = s1 + s2 + s3 + s4 + s5 + 128
				_, cached = defaultVerifierProofCache.get(cacheKey)
			}
		}
	}
	if !cached {
		if in.AnchoredCheckpoint != nil {
			if err := nex.VerifyAnchoredProtocolV3Transcript(authSet, spec, in.Transcript, *in.AnchoredCheckpoint); err != nil {
				item.Error = err.Error()
				return item
			}
		} else if cv, ok := spec.SoDValidator.(*nex.CausalSoDValidator); ok {
			if err := cv.VerifyTranscriptAndProof(spec, in.Transcript); err != nil {
				item.Error = err.Error()
				return item
			}
		} else {
			if err := nex.VerifyProtocolV3Transcript(spec, in.Transcript); err != nil {
				item.Error = err.Error()
				return item
			}
		}
		if cacheKey != "" {
			defaultVerifierProofCache.put(cacheKey, struct{}{}, cacheCost)
		}
	}

	item.Verified = true
	item.Detail = fmt.Sprintf("protocol_id=%s stages=%d transitions=%d causal_sod=%v anchored=%v",
		spec.ProtocolID, len(in.Transcript.Stages), len(in.Transcript.Transitions), hasCausalSoD, in.AnchoredCheckpoint != nil)
	return item
}

// VerifyEpochChainInput verifies a QuorumCertificate, EpochCommit chain/subchain,
// and/or CertifiedCheckpoints against the supplied AuthoritySet offline.
func VerifyEpochChainInput(name string, in EpochChainVerifyInput) ProofCheckItem {
	item := ProofCheckItem{Kind: "epoch_chain", Name: name}
	authSet, err := resolveVerifierAuthoritySet(in.AuthoritySet, in.AuthorityMembers)
	if err != nil {
		item.Error = err.Error()
		return item
	}
	if in.QuorumCert == nil && len(in.Commits) == 0 && len(in.Checkpoints) == 0 {
		item.Error = "empty epoch chain input: supply quorum_cert, commits, or checkpoints"
		return item
	}

	var cacheKey string
	var cacheCost int64
	cached := false
	dAuth, s1, ok1 := verifierCanonicalDigest(authSet)
	dQC, s2, ok2 := verifierCanonicalDigest(in.QuorumCert)
	dCM, s3, ok3 := verifierCanonicalDigest(in.Commits)
	dCP, s4, ok4 := verifierCanonicalDigest(in.Checkpoints)
	if ok1 && ok2 && ok3 && ok4 {
		var hBuf [8]byte
		binary.LittleEndian.PutUint64(hBuf[:], in.StartHeight)
		cacheKey = verifierCacheKey("pv_epoch_chain/v1",
			[]byte(dAuth),
			[]byte(dQC),
			[]byte(dCM),
			[]byte(dCP),
			[]byte(in.AnchorPrevHash),
			hBuf[:],
		)
		cacheCost = s1 + s2 + s3 + s4 + 128
		_, cached = defaultVerifierProofCache.get(cacheKey)
	}

	tailStateRoot := ""
	if in.QuorumCert != nil {
		if !cached {
			if err := nex.VerifyQuorumCertificate(authSet, *in.QuorumCert); err != nil {
				item.Error = err.Error()
				return item
			}
		}
		if in.ExpectedClusterID != "" && in.QuorumCert.ClusterID != in.ExpectedClusterID {
			item.Error = fmt.Sprintf("quorum_cert cluster_id mismatch: got %q want %q", in.QuorumCert.ClusterID, in.ExpectedClusterID)
			return item
		}
		tailStateRoot = in.QuorumCert.StateRoot
	}

	if len(in.Commits) > 0 {
		if !cached {
			if in.AnchorPrevHash != "" || in.StartHeight > 0 {
				if err := nex.VerifyEpochSubchain(authSet, in.AnchorPrevHash, in.StartHeight, in.Commits); err != nil {
					item.Error = err.Error()
					return item
				}
			} else {
				if err := nex.VerifyEpochChain(authSet, in.Commits); err != nil {
					item.Error = err.Error()
					return item
				}
			}
		}
		for i, c := range in.Commits {
			if in.ExpectedClusterID != "" && c.ClusterID != in.ExpectedClusterID {
				item.Error = fmt.Sprintf("commit[%d] cluster_id mismatch: got %q want %q", i, c.ClusterID, in.ExpectedClusterID)
				return item
			}
		}
		tailStateRoot = in.Commits[len(in.Commits)-1].StateRoot
	}

	if len(in.Checkpoints) > 0 {
		if !cached {
			if err := nex.VerifyReplicatedCheckpoints(authSet, in.Checkpoints); err != nil {
				item.Error = err.Error()
				return item
			}
		}
		for i, cp := range in.Checkpoints {
			if in.ExpectedClusterID != "" && cp.Commit.ClusterID != in.ExpectedClusterID {
				item.Error = fmt.Sprintf("checkpoint[%d] cluster_id mismatch: got %q want %q", i, cp.Commit.ClusterID, in.ExpectedClusterID)
				return item
			}
		}
		tailStateRoot = in.Checkpoints[len(in.Checkpoints)-1].Commit.StateRoot
	}
	if !cached && cacheKey != "" {
		defaultVerifierProofCache.put(cacheKey, struct{}{}, cacheCost)
	}

	if in.ExpectedStateRoot != "" && tailStateRoot != in.ExpectedStateRoot {
		item.Error = fmt.Sprintf("state_root mismatch: got %q want %q", tailStateRoot, in.ExpectedStateRoot)
		return item
	}

	item.Verified = true
	item.Detail = fmt.Sprintf("authorities=%d commits=%d checkpoints=%d has_qc=%v subchain=%v",
		len(authSet.Members), len(in.Commits), len(in.Checkpoints), in.QuorumCert != nil, in.AnchorPrevHash != "" || in.StartHeight > 0)
	return item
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
