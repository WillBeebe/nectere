package execagents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	thresholdCustodianAgentName     = "threshold-decrypt-custodian"
	envThresholdShareFile           = "NECTERE_THRESHOLD_SHARE_FILE"
	minThresholdModulusBits         = 3072
	minThresholdModulusBytes        = minThresholdModulusBits / 8 // 384 bytes
	maxThresholdShareFileBytes      = 1 << 20
	thresholdShareZKStatSecBits     = 128
	thresholdShareProofDomain       = "nexum/he/threshold-paillier-share/v3\x00"
	twoPhaseThresholdPartialCtxDom  = "nexum/v3/accord-twophase-threshold/partial-ctx/v3\x00"
	twoPhaseThresholdPartialSignDom = "nexum/v3/accord-twophase-threshold/partial-sig/v3\x00"
	twoPhaseThresholdAggHashDom     = "nexum/v3/accord-twophase-threshold/aggregate/v3\x00"
	thresholdSlotApproveCountName   = "approve_count"
	thresholdSlotApproveWeightName  = "approve_weight"
	thresholdSlotDissentCountName   = "dissent_count"
	thresholdSlotDissentWeightName  = "dissent_weight"
)

// ThresholdCustodianPayload configures one deterministic (t,n)-Threshold Paillier custodian turn.
type ThresholdCustodianPayload struct {
	SwarmID               string                   `json:"swarm_id,omitempty"`
	GateID                string                   `json:"gate_id,omitempty"`
	Mode                  string                   `json:"mode,omitempty"` // "" (auto) | "external" | "local_split"
	ShareFile             string                   `json:"share_file,omitempty"`
	SharePath             string                   `json:"share_path,omitempty"`
	ContributePartial     *bool                    `json:"contribute_partial,omitempty"`
	ThresholdPublicKey    json.RawMessage          `json:"threshold_public_key,omitempty"`
	ThresholdPublicBundle json.RawMessage          `json:"threshold_public_bundle,omitempty"`
	ThresholdAuthorities  []nex.ThresholdAuthority `json:"threshold_authorities,omitempty"`
	ThresholdBits         int                      `json:"threshold_bits,omitempty"`
	CreatedAt             int64                    `json:"created_at,omitempty"`
	AllowWait             bool                     `json:"allow_wait,omitempty"`
	Park                  *bool                    `json:"park,omitempty"`
	WakeMode              string                   `json:"wake_mode,omitempty"`
	WaitSwarmID           string                   `json:"wait_swarm_id,omitempty"`
}

// ExternalThresholdShareFile defines the strict 0600 on-disk schema for external
// non-custodial authority share custody (zero single-host master key exposure).
type ExternalThresholdShareFile struct {
	Version              int                      `json:"version,omitempty"`
	SwarmID              string                   `json:"swarm_id,omitempty"`
	GateID               string                   `json:"gate_id,omitempty"`
	AccordID             string                   `json:"accord_id,omitempty"`
	AuthorityIndex       int                      `json:"authority_index,omitempty"`
	Index                int                      `json:"index,omitempty"`
	AuthorityActor       string                   `json:"authority_actor,omitempty"`
	ShareBytes           string                   `json:"share_bytes,omitempty"`
	Share                string                   `json:"share,omitempty"`
	SigningKey           string                   `json:"signing_key,omitempty"`
	EncryptionKey        string                   `json:"encryption_key,omitempty"`
	Identity             *nex.Identity            `json:"identity,omitempty"`
	ThresholdPublicKey   json.RawMessage          `json:"threshold_public_key,omitempty"`
	PublicKey            json.RawMessage          `json:"public_key,omitempty"`
	ThresholdAuthorities []nex.ThresholdAuthority `json:"threshold_authorities,omitempty"`
	Authorities          []nex.ThresholdAuthority `json:"authorities,omitempty"`
}

// ThresholdAccordGateResult reports readiness gate evaluation and action for one Accord.
type ThresholdAccordGateResult struct {
	GateID                 string `json:"gate_id"`
	AccordID               string `json:"accord_id"`
	Mode                   string `json:"mode,omitempty"`
	Ready                  bool   `json:"ready"`
	Contributed            bool   `json:"contributed"`
	ShareWiped             bool   `json:"share_wiped,omitempty"`
	AuthorityIndex         int    `json:"authority_index,omitempty"`
	AuthorityActor         string `json:"authority_actor,omitempty"`
	ModulusBits            int    `json:"modulus_bits,omitempty"`
	ModulusBytes           int    `json:"modulus_bytes,omitempty"`
	FreezeCommitmentDigest string `json:"freeze_commitment_digest,omitempty"`
	AggregateDigest        string `json:"aggregate_digest,omitempty"`
	BallotsCast            int    `json:"ballots_cast"`
	RequiredBallots        int    `json:"required_ballots"`
	BlockedReason          string `json:"blocked_reason,omitempty"`
}

// ThresholdCustodianResult is the structured turn output of threshold-decrypt-custodian.
// Note: zero board posts are ever emitted by this engine.
type ThresholdCustodianResult struct {
	SwarmID         string                      `json:"swarm_id"`
	Action          string                      `json:"action"`
	ProcessedCount  int                         `json:"processed_count"`
	SkippedCount    int                         `json:"skipped_count"`
	BoardPostsCount int                         `json:"board_posts_count"`
	Parked          bool                        `json:"parked"`
	Accords         []ThresholdAccordGateResult `json:"accords,omitempty"`
}

// ThresholdCustodianEngine implements Tier-1 Style #3 zero-token RoleOperator
// "threshold-decrypt-custodian".
type ThresholdCustodianEngine struct {
	getenv func(string) string
	now    func() time.Time
}

// NewThresholdCustodianEngine constructs a deterministic zero-token threshold-decrypt-custodian.
func NewThresholdCustodianEngine() *ThresholdCustodianEngine {
	return &ThresholdCustodianEngine{
		getenv: os.Getenv,
		now:    func() time.Time { return time.Now().UTC() },
	}
}

func (e *ThresholdCustodianEngine) Name() string { return thresholdCustodianAgentName }

func (e *ThresholdCustodianEngine) Capabilities() []string {
	return []string{
		"inspect_threshold_accords",
		"external_0600_share_custody",
		"chaum_pedersen_partial_decrypt",
		"local_split_contribute_partial",
		"zero_board_posts",
		"memory_wipe",
	}
}

type thresholdSwarmResp struct {
	Swarm struct {
		SwarmID     string                         `json:"swarm_id"`
		AccordOrder []string                       `json:"accord_order"`
		Accords     map[string]thresholdAccordJSON `json:"accords"`
		Tasks       map[string]thresholdTaskJSON   `json:"tasks"`
	} `json:"swarm"`
}

type thresholdTaskJSON struct {
	Name       string          `json:"name"`
	Status     string          `json:"status"`
	ResultHash string          `json:"result_hash"`
	Result     json.RawMessage `json:"result"`
}

type thresholdAccordJSON struct {
	GateID                     string                   `json:"gate_id"`
	AccordID                   string                   `json:"accord_id"`
	Privacy                    string                   `json:"privacy"`
	ConsensusMode              string                   `json:"consensus_mode"`
	ThresholdEnabled           bool                     `json:"threshold_enabled"`
	ThresholdT                 int                      `json:"threshold_t"`
	Threshold                  int                      `json:"threshold"`
	ThresholdN                 int                      `json:"threshold_n"`
	TotalAuthorities           int                      `json:"total_authorities"`
	ThresholdBits              int                      `json:"threshold_bits"`
	Phase                      string                   `json:"phase"`
	Head                       string                   `json:"head"`
	AllowProposals             bool                     `json:"allow_proposals"`
	Voters                     []string                 `json:"voters"`
	Quorum                     int                      `json:"quorum"`
	MinParticipationCount      int                      `json:"min_participation_count"`
	Ballots                    []thresholdBallotJSON    `json:"ballots"`
	FinalizedVoters            map[string]bool          `json:"finalized_voters"`
	EvidenceTasks              []string                 `json:"evidence_tasks"`
	EvidenceProtocols          []thresholdEvidenceProto `json:"evidence_protocols"`
	AttestedEvidence           []thresholdAttestedEv    `json:"attested_evidence"`
	HasAttestedEvidence        bool                     `json:"-"`
	PendingDeferredEvidence    *int                     `json:"pending_deferred_evidence"`
	HasPendingDeferredEvidence *bool                    `json:"has_pending_deferred_evidence"`
	GuardStatuses              []nex.OptionGuardStatus  `json:"guard_statuses"`
	FreezePhase                string                   `json:"freeze_phase"`
	FreezeCommitmentDigest     string                   `json:"freeze_commitment_digest"`
	ProposalPolicy             *struct {
		Closed                 bool   `json:"closed"`
		FreezePhase            string `json:"freeze_phase"`
		FreezeCommitmentDigest string `json:"freeze_commitment_digest"`
		ThresholdT             int    `json:"threshold_t"`
		ThresholdN             int    `json:"threshold_n"`
	} `json:"proposal_policy"`
	ThresholdPublicKey    json.RawMessage          `json:"threshold_public_key"`
	ThresholdPublicBundle json.RawMessage          `json:"threshold_public_bundle"`
	ThresholdAuthorities  []nex.ThresholdAuthority `json:"threshold_authorities"`
}

type thresholdBallotJSON struct {
	Voter     string `json:"voter"`
	Sealed    bool   `json:"sealed"`
	Finalized *bool  `json:"finalized,omitempty"`
}

type thresholdEvidenceProto struct {
	ID         string `json:"id"`
	ProtocolID string `json:"protocol_id"`
	TaskName   string `json:"task_name"`
}

type thresholdAttestedEv struct {
	EvidenceID string `json:"evidence_id"`
}

type thresholdPublicBundleWire struct {
	Threshold   int                      `json:"threshold"`
	Total       int                      `json:"total"`
	PublicKey   json.RawMessage          `json:"threshold_public_key"`
	PublicKeyV2 json.RawMessage          `json:"public_key"`
	Authorities []nex.ThresholdAuthority `json:"threshold_authorities"`
	AuthsAlias  []nex.ThresholdAuthority `json:"authorities"`
}

func (e *ThresholdCustodianEngine) HandleTurn(ctx context.Context, client SidecarClient, auth activeconv.ExecAuthEnvelope, req TurnRequest) (TurnResponse, error) {
	in, now, errResp, err := parseTurnAndNow[ThresholdCustodianPayload](req, thresholdCustodianAgentName, e.now, nil)
	if err != nil {
		return errResp, err
	}
	if client == nil {
		return failClosed(thresholdCustodianAgentName, "sidecar client unavailable")
	}
	swarmID := firstNonEmpty(in.SwarmID, req.SwarmID, auth.SwarmID)
	if swarmID == "" {
		return failClosed(thresholdCustodianAgentName, "swarm_id is required")
	}
	if in.ThresholdBits > 0 && in.ThresholdBits < minThresholdModulusBits {
		return failClosed(thresholdCustodianAgentName, fmt.Sprintf("threshold_bits (%d) < %d-bit minimum (%d bytes)", in.ThresholdBits, minThresholdModulusBits, minThresholdModulusBytes))
	}

	var swarmResp thresholdSwarmResp
	if err := client.GetJSON(ctx, "/api/swarms/"+url.PathEscape(swarmID), &swarmResp); err != nil {
		return TurnResponse{Action: "error", Summary: fmt.Sprintf("fetch swarm %s failed", swarmID)}, fmt.Errorf("%s: fetch swarm %s: %w", thresholdCustodianAgentName, swarmID, err)
	}

	gateIDFilter := strings.TrimSpace(in.GateID)
	candidates, err := selectThresholdAccords(swarmResp, gateIDFilter)
	if err != nil {
		return failClosed(thresholdCustodianAgentName, err.Error())
	}

	park := derefOr(in.Park, true)
	mcpCalls := 0
	sharePath := firstNonEmpty(in.ShareFile, in.SharePath, req.Meta["share_file"], req.Meta["share_path"], e.getenv(envThresholdShareFile))

	if len(candidates) == 0 {
		parked := false
		if park {
			if err := callCustodianWait(ctx, client, firstNonEmpty(in.WaitSwarmID, swarmID), in.WakeMode, &mcpCalls); err != nil {
				return TurnResponse{Action: "wait_failed", Summary: fmt.Sprintf("nex_wait failed: %v", err), MCPCalls: mcpCalls}, err
			}
			parked = true
		}
		res := ThresholdCustodianResult{SwarmID: swarmID, Action: "parked_idle", Parked: parked}
		return TurnResponse{
			Action:   "parked_idle",
			Summary:  fmt.Sprintf("threshold-decrypt-custodian found no open threshold Accords on %s (parked=%v)", swarmID, parked),
			Data:     res,
			MCPCalls: mcpCalls,
		}, nil
	}

	var (
		results         []ThresholdAccordGateResult
		processedCount  int
		skippedCount    int
		fatalGateErr    error
		firstBlockCause string
	)

	for _, acc := range candidates {
		gateRes, execMode, pkBytes, pkAuthorities, ready, fatalErr := evaluateThresholdAccordGates(acc, swarmResp.Swarm.Tasks, in, sharePath)
		if fatalErr != nil {
			fatalGateErr = fatalErr
			gateRes.BlockedReason = fatalErr.Error()
			results = append(results, gateRes)
			break
		}
		if !ready {
			skippedCount++
			if firstBlockCause == "" {
				firstBlockCause = fmt.Sprintf("%s: %s", acc.GateID, gateRes.BlockedReason)
			}
			results = append(results, gateRes)
			continue
		}

		switch execMode {
		case "external":
			updatedRes, err := e.executeExternalCustody(ctx, client, swarmID, acc, gateRes, sharePath, pkBytes, pkAuthorities, in.CreatedAt, now, &mcpCalls)
			if err != nil {
				return TurnResponse{
					Action:   "fail_closed",
					Summary:  fmt.Sprintf("threshold-decrypt-custodian external custody failed on %s: %v", acc.GateID, err),
					Data:     ThresholdCustodianResult{SwarmID: swarmID, Action: "fail_closed", Accords: append(results, updatedRes)},
					MCPCalls: mcpCalls,
				}, err
			}
			processedCount++
			results = append(results, updatedRes)

		case "local_split":
			updatedRes, err := executeLocalSplitPartial(ctx, client, swarmID, acc, gateRes, &mcpCalls)
			if err != nil {
				return TurnResponse{
					Action:   "fail_closed",
					Summary:  fmt.Sprintf("threshold-decrypt-custodian local_split failed on %s: %v", acc.GateID, err),
					Data:     ThresholdCustodianResult{SwarmID: swarmID, Action: "fail_closed", Accords: append(results, updatedRes)},
					MCPCalls: mcpCalls,
				}, err
			}
			processedCount++
			results = append(results, updatedRes)

		default:
			return failClosed(thresholdCustodianAgentName, fmt.Sprintf("unsupported custody mode %q for Accord %s", execMode, acc.GateID))
		}
	}

	if fatalGateErr != nil {
		return TurnResponse{
			Action:   "fail_closed",
			Summary:  fmt.Sprintf("threshold-decrypt-custodian fail-closed: %v", fatalGateErr),
			Data:     ThresholdCustodianResult{SwarmID: swarmID, Action: "fail_closed", Accords: results},
			MCPCalls: mcpCalls,
		}, fatalGateErr
	}

	if processedCount == 0 && skippedCount > 0 && !in.AllowWait {
		return TurnResponse{
			Action:   "fail_closed",
			Summary:  fmt.Sprintf("threshold-decrypt-custodian blocked: %s", firstBlockCause),
			Data:     ThresholdCustodianResult{SwarmID: swarmID, Action: "fail_closed", SkippedCount: skippedCount, Accords: results},
			MCPCalls: mcpCalls,
		}, fmt.Errorf("%s: accord readiness gate failed: %s (fail closed)", thresholdCustodianAgentName, firstBlockCause)
	}

	parked := false
	if park {
		if err := callCustodianWait(ctx, client, firstNonEmpty(in.WaitSwarmID, swarmID), in.WakeMode, &mcpCalls); err != nil {
			return TurnResponse{Action: "wait_failed", Summary: fmt.Sprintf("partial submitted but nex_wait failed: %v", err), MCPCalls: mcpCalls}, err
		}
		parked = true
	}

	action := "partial_submitted"
	if processedCount == 0 {
		action = "waiting_gates"
	}
	out := ThresholdCustodianResult{
		SwarmID:        swarmID,
		Action:         action,
		ProcessedCount: processedCount,
		SkippedCount:   skippedCount,
		Parked:         parked,
		Accords:        results,
	}
	return TurnResponse{
		Action:   action,
		Summary:  fmt.Sprintf("threshold-decrypt-custodian %s on %s (processed=%d, skipped=%d, parked=%v)", action, swarmID, processedCount, skippedCount, parked),
		Data:     out,
		MCPCalls: mcpCalls,
	}, nil
}

func selectThresholdAccords(resp thresholdSwarmResp, gateIDFilter string) ([]thresholdAccordJSON, error) {
	if gateIDFilter != "" {
		acc, ok := resp.Swarm.Accords[gateIDFilter]
		if !ok {
			return nil, fmt.Errorf("accord %q not found", gateIDFilter)
		}
		if acc.GateID == "" {
			acc.GateID = gateIDFilter
		}
		if !isThresholdAccord(acc) {
			return nil, fmt.Errorf("accord %q is not threshold_paillier / threshold_enabled", gateIDFilter)
		}
		if !strings.EqualFold(strings.TrimSpace(acc.Phase), string(nex.AccordPhaseOpen)) {
			return nil, nil
		}
		return []thresholdAccordJSON{acc}, nil
	}

	seen := make(map[string]bool, len(resp.Swarm.Accords))
	var ordered []string
	for _, gid := range resp.Swarm.AccordOrder {
		if _, ok := resp.Swarm.Accords[gid]; ok && !seen[gid] {
			seen[gid] = true
			ordered = append(ordered, gid)
		}
	}
	var extra []string
	for gid := range resp.Swarm.Accords {
		if !seen[gid] {
			extra = append(extra, gid)
		}
	}
	slices.Sort(extra)
	ordered = append(ordered, extra...)

	var out []thresholdAccordJSON
	for _, gid := range ordered {
		acc := resp.Swarm.Accords[gid]
		if acc.GateID == "" {
			acc.GateID = gid
		}
		if isThresholdAccord(acc) && strings.EqualFold(strings.TrimSpace(acc.Phase), string(nex.AccordPhaseOpen)) {
			out = append(out, acc)
		}
	}
	return out, nil
}

func isThresholdAccord(acc thresholdAccordJSON) bool {
	if strings.EqualFold(strings.TrimSpace(acc.Privacy), "threshold_paillier") || acc.ThresholdEnabled {
		return true
	}
	cm := strings.ToLower(strings.TrimSpace(acc.ConsensusMode))
	if cm == "threshold_paillier" || cm == "threshold_paillier_local_split" {
		return true
	}
	return acc.ThresholdT >= 2 || acc.Threshold >= 2 || (acc.ProposalPolicy != nil && acc.ProposalPolicy.ThresholdT >= 2)
}

func evaluateThresholdAccordGates(
	acc thresholdAccordJSON,
	tasks map[string]thresholdTaskJSON,
	in ThresholdCustodianPayload,
	sharePath string,
) (res ThresholdAccordGateResult, execMode string, pkRaw json.RawMessage, authorities []nex.ThresholdAuthority, ready bool, fatalErr error) {
	var policyFreezeDigest, policyFreezePhase string
	if acc.ProposalPolicy != nil {
		policyFreezeDigest = acc.ProposalPolicy.FreezeCommitmentDigest
		policyFreezePhase = acc.ProposalPolicy.FreezePhase
	}
	freezeDigest := firstNonEmpty(acc.FreezeCommitmentDigest, policyFreezeDigest)
	freezePhase := firstNonEmpty(acc.FreezePhase, policyFreezePhase)

	votedActors := countUniqueFinalizedVoters(acc)
	requiredBallots := requiredBallotQuorum(acc)

	res = ThresholdAccordGateResult{
		GateID:                 acc.GateID,
		AccordID:               acc.AccordID,
		FreezeCommitmentDigest: freezeDigest,
		BallotsCast:            votedActors,
		RequiredBallots:        requiredBallots,
	}

	// Determine custody mode cleanly before executing.
	modeNorm := strings.ToLower(strings.TrimSpace(in.Mode))
	switch {
	case modeNorm == "external":
		execMode = "external"
	case modeNorm == "local_split":
		execMode = "local_split"
	case sharePath != "":
		execMode = "external"
	case derefOr(in.ContributePartial, false):
		execMode = "local_split"
	case strings.EqualFold(strings.TrimSpace(acc.ConsensusMode), "threshold_paillier_local_split"):
		execMode = "local_split"
	case strings.EqualFold(strings.TrimSpace(acc.ConsensusMode), "threshold_paillier"):
		execMode = "external"
	default:
		execMode = "external"
	}
	res.Mode = execMode

	// Validate >= 3072-bit (>= 384-byte) modulus whenever public key or bit width is present.
	if acc.ThresholdBits > 0 && acc.ThresholdBits < minThresholdModulusBits {
		return res, execMode, nil, nil, false, fmt.Errorf("accord %s threshold_bits=%d < %d-bit minimum (%d bytes)", acc.GateID, acc.ThresholdBits, minThresholdModulusBits, minThresholdModulusBytes)
	}
	pkRaw, authorities = extractPublicKeyAndAuthorities(acc, in)
	if len(bytes.TrimSpace(pkRaw)) > 0 {
		pk, err := parseAndValidateThresholdPK(pkRaw)
		if err != nil {
			return res, execMode, nil, nil, false, fmt.Errorf("accord %s invalid threshold modulus: %w", acc.GateID, err)
		}
		res.ModulusBits = pk.KeySize()
		res.ModulusBytes = len(pk.NBytes())
	}

	// Gate 1: Frozen FreezeCommitmentDigest.
	if freezeDigest == "" {
		res.BlockedReason = "freeze_commitment_digest is missing (Accord proposals not frozen)"
		return res, execMode, pkRaw, authorities, false, nil
	}
	if strings.EqualFold(freezePhase, string(nex.TwoPhaseOpenProposals)) ||
		(freezePhase != "" && !strings.EqualFold(freezePhase, string(nex.TwoPhaseSealedVoting))) {
		res.BlockedReason = fmt.Sprintf("accord freeze_phase=%q is not sealed_voting", freezePhase)
		return res, execMode, pkRaw, authorities, false, nil
	}
	if acc.AllowProposals && acc.ProposalPolicy != nil && !acc.ProposalPolicy.Closed {
		res.BlockedReason = "proposal_policy is not closed"
		return res, execMode, pkRaw, authorities, false, nil
	}

	// Gate 2: Ballot quorum.
	if requiredBallots <= 0 || votedActors < requiredBallots {
		res.BlockedReason = fmt.Sprintf("ballot quorum not met (%d/%d)", votedActors, requiredBallots)
		return res, execMode, pkRaw, authorities, false, nil
	}

	// Gate 3: Zero pending deferred evidence.
	if pending, reason := accordHasPendingDeferredEvidence(acc, tasks); pending {
		res.BlockedReason = reason
		return res, execMode, pkRaw, authorities, false, nil
	}

	// Gate 4: External mode requires a share_file.
	if execMode == "external" && strings.TrimSpace(sharePath) == "" {
		return res, execMode, pkRaw, authorities, false, fmt.Errorf("accord %s requires 0600 share_file for external threshold custody", acc.GateID)
	}

	res.Ready = true
	return res, execMode, pkRaw, authorities, true, nil
}

func countUniqueFinalizedVoters(acc thresholdAccordJSON) int {
	voted := make(map[string]bool, len(acc.Ballots))
	for _, b := range acc.Ballots {
		v := strings.TrimSpace(b.Voter)
		if v == "" {
			continue
		}
		if b.Finalized != nil && !*b.Finalized {
			continue
		}
		if len(acc.FinalizedVoters) > 0 {
			if fin, has := acc.FinalizedVoters[v]; has && !fin {
				continue
			}
		}
		voted[v] = true
	}
	return len(voted)
}

func requiredBallotQuorum(acc thresholdAccordJSON) int {
	if acc.Quorum > 0 {
		return acc.Quorum
	}
	if acc.MinParticipationCount > 0 {
		return acc.MinParticipationCount
	}
	return len(acc.Voters)
}

func accordHasPendingDeferredEvidence(acc thresholdAccordJSON, tasks map[string]thresholdTaskJSON) (bool, string) {
	if acc.HasPendingDeferredEvidence != nil && *acc.HasPendingDeferredEvidence {
		return true, "pending deferred evidence (has_pending_deferred_evidence=true)"
	}
	if acc.PendingDeferredEvidence != nil && *acc.PendingDeferredEvidence > 0 {
		return true, fmt.Sprintf("pending deferred evidence count=%d", *acc.PendingDeferredEvidence)
	}

	satisfied := make(map[string]bool)
	for _, ae := range acc.AttestedEvidence {
		if id := strings.TrimSpace(ae.EvidenceID); id != "" {
			satisfied[id] = true
		}
	}
	for _, gs := range acc.GuardStatuses {
		for _, id := range gs.SatisfiedEvidenceIDs {
			if id = strings.TrimSpace(id); id != "" {
				satisfied[id] = true
			}
		}
		for _, fp := range gs.FailedPredicates {
			if fp.Op != nex.GuardNotAttested && strings.Contains(strings.ToLower(fp.Reason), "evidence not attested") {
				return true, fmt.Sprintf("pending deferred evidence %q on option %q", fp.EvidenceID, gs.OptionID)
			}
		}
	}

	isTaskFinalized := func(tn string) bool {
		t, ok := tasks[tn]
		if !ok {
			return false
		}
		st := strings.ToLower(strings.TrimSpace(t.Status))
		return st == "accepted" || st == "rejected" || st == "incomplete"
	}

	hasAttestedList := acc.HasAttestedEvidence || acc.AttestedEvidence != nil

	for _, rawTN := range acc.EvidenceTasks {
		tn := strings.TrimSpace(rawTN)
		if tn == "" || satisfied[tn] {
			continue
		}
		if hasAttestedList {
			return true, fmt.Sprintf("pending deferred evidence task %q not attested", tn)
		}
		if !isTaskFinalized(tn) {
			return true, fmt.Sprintf("pending deferred evidence task %q not finalized", tn)
		}
	}

	for _, ep := range acc.EvidenceProtocols {
		id := strings.TrimSpace(ep.ID)
		tn := strings.TrimSpace(ep.TaskName)
		if (id != "" && satisfied[id]) || (tn != "" && satisfied[tn]) {
			continue
		}
		if hasAttestedList {
			return true, fmt.Sprintf("pending deferred evidence protocol %q not attested", firstNonEmpty(id, tn))
		}
		if tn == "" || !isTaskFinalized(tn) {
			return true, fmt.Sprintf("pending deferred evidence protocol %q not attested", firstNonEmpty(id, tn))
		}
	}
	return false, ""
}

func extractPublicKeyAndAuthorities(acc thresholdAccordJSON, in ThresholdCustodianPayload) (json.RawMessage, []nex.ThresholdAuthority) {
	var bundle thresholdPublicBundleWire
	for _, rawBundle := range []json.RawMessage{in.ThresholdPublicBundle, acc.ThresholdPublicBundle} {
		if len(bytes.TrimSpace(rawBundle)) > 0 && !bytes.Equal(bytes.TrimSpace(rawBundle), []byte("null")) {
			_ = json.Unmarshal(rawBundle, &bundle)
			break
		}
	}
	pkRaw := firstRawNonNull(in.ThresholdPublicKey, acc.ThresholdPublicKey, bundle.PublicKey, bundle.PublicKeyV2)
	auths := in.ThresholdAuthorities
	if len(auths) == 0 {
		auths = acc.ThresholdAuthorities
	}
	if len(auths) == 0 {
		if len(bundle.Authorities) > 0 {
			auths = bundle.Authorities
		} else if len(bundle.AuthsAlias) > 0 {
			auths = bundle.AuthsAlias
		}
	}
	return pkRaw, auths
}

func (e *ThresholdCustodianEngine) executeExternalCustody(
	ctx context.Context,
	client SidecarClient,
	swarmID string,
	acc thresholdAccordJSON,
	gateRes ThresholdAccordGateResult,
	sharePath string,
	fallbackPKRaw json.RawMessage,
	fallbackAuths []nex.ThresholdAuthority,
	explicitCreatedAt int64,
	now time.Time,
	mcpCalls *int,
) (ThresholdAccordGateResult, error) {
	secret, err := loadExternal0600ShareFile(sharePath, acc, fallbackPKRaw, fallbackAuths)
	if err != nil {
		return gateRes, err
	}
	defer secret.Wipe()

	gateRes.AuthorityIndex = secret.index
	gateRes.AuthorityActor = secret.actor
	gateRes.ModulusBits = secret.pkView.KeySize()
	gateRes.ModulusBytes = len(secret.pkView.NBytes())

	// Step 1: prepare_threshold_snapshot (pure public homomorphic aggregate snapshot).
	*mcpCalls++
	snapCallRes, err := client.CallMCP(ctx, "nex_accord_resolve", map[string]any{
		"swarm_id":                   swarmID,
		"gate_id":                    acc.GateID,
		"prepare_threshold_snapshot": true,
	})
	if err != nil {
		return gateRes, fmt.Errorf("prepare_threshold_snapshot: %w", err)
	}
	snap, err := decodeThresholdSnapshotResult(snapCallRes)
	if err != nil {
		return gateRes, fmt.Errorf("decode TwoPhaseThresholdSnapshot: %w", err)
	}
	if acc.AccordID != "" && snap.AccordID != acc.AccordID {
		return gateRes, fmt.Errorf("snapshot accord_id %q mismatches %q", snap.AccordID, acc.AccordID)
	}
	if snap.FreezeCommitmentDigest != gateRes.FreezeCommitmentDigest {
		return gateRes, fmt.Errorf("snapshot freeze_commitment_digest %q mismatches %q", snap.FreezeCommitmentDigest, gateRes.FreezeCommitmentDigest)
	}
	if wantDig := computeCustodianAggregateDigest(snap); snap.AggregateDigest == "" || snap.AggregateDigest != wantDig {
		return gateRes, fmt.Errorf("snapshot aggregate_digest mismatch: got %q want %q", snap.AggregateDigest, wantDig)
	}
	gateRes.AggregateDigest = snap.AggregateDigest

	// Step 2: compute offline Chaum-Pedersen verifiable partial decryption.
	createdAt := explicitCreatedAt
	if createdAt <= 0 {
		// Use UnixMilli (< 2^53) so CreatedAt remains exact even across float64 JSON map[string]any MCP gateways.
		createdAt = max(int64(1), now.UnixMilli())
	}
	partial, err := computeOfflineThresholdPartial(secret, snap, createdAt)
	// Step 3: immediately Wipe() secret share & private keys before network submission.
	secret.Wipe()
	gateRes.ShareWiped = secret.wiped
	if err != nil {
		return gateRes, fmt.Errorf("compute offline Chaum-Pedersen partial: %w", err)
	}

	// Offline self-verify partial against public key & roster before sending.
	if err := nex.VerifyTwoPhaseThresholdPartialWithHandle(secret.pkView.handle, secret.authorities, snap, partial); err != nil {
		return gateRes, fmt.Errorf("offline VerifyTwoPhaseThresholdPartialWithHandle failed: %w", err)
	}

	// Step 4: submit via nex_accord_resolve(threshold_partial=...).
	*mcpCalls++
	if _, err := client.CallMCP(ctx, "nex_accord_resolve", map[string]any{
		"swarm_id":          swarmID,
		"gate_id":           acc.GateID,
		"threshold_partial": partial,
	}); err != nil {
		return gateRes, fmt.Errorf("submit threshold_partial: %w", err)
	}
	gateRes.Contributed = true
	return gateRes, nil
}

func executeLocalSplitPartial(
	ctx context.Context,
	client SidecarClient,
	swarmID string,
	acc thresholdAccordJSON,
	gateRes ThresholdAccordGateResult,
	mcpCalls *int,
) (ThresholdAccordGateResult, error) {
	*mcpCalls++
	res, err := client.CallMCP(ctx, "nex_accord_resolve", map[string]any{
		"swarm_id":           swarmID,
		"gate_id":            acc.GateID,
		"contribute_partial": true,
	})
	if err != nil {
		return gateRes, fmt.Errorf("contribute_partial: %w", err)
	}
	if m, ok := res.StructuredContent.(map[string]any); ok {
		if rawP, ok := m["partial"]; ok && rawP != nil {
			if rawB, mErr := json.Marshal(rawP); mErr == nil {
				var partial nex.TwoPhaseThresholdPartialDecryption
				if json.Unmarshal(rawB, &partial) == nil {
					gateRes.AuthorityIndex = partial.AuthorityIndex
					gateRes.AuthorityActor = partial.AuthorityActor
					gateRes.AggregateDigest = partial.AggregateDigest
				}
			}
		}
	}
	gateRes.Contributed = true
	return gateRes, nil
}

func callCustodianWait(ctx context.Context, client SidecarClient, swarmID, wakeMode string, mcpCalls *int) error {
	args := map[string]any{
		"wake_mode": firstNonEmpty(wakeMode, "mentions"),
	}
	setIfNonEmpty(args, "swarm_id", swarmID)
	*mcpCalls++
	_, err := client.CallMCP(ctx, "nex_wait", args)
	return err
}

func decodeThresholdSnapshotResult(res *MCPCallResult) (nex.TwoPhaseThresholdSnapshot, error) {
	var snap nex.TwoPhaseThresholdSnapshot
	if res == nil {
		return snap, errors.New("nil MCPCallResult")
	}
	if res.StructuredContent != nil {
		raw, err := json.Marshal(res.StructuredContent)
		if err != nil {
			return snap, err
		}
		if err := json.Unmarshal(raw, &snap); err != nil {
			return snap, err
		}
		if snap.AccordID != "" || len(snap.Aggregates) > 0 {
			return snap, nil
		}
	}
	if txt := strings.TrimSpace(res.FirstText()); strings.HasPrefix(txt, "{") {
		if err := json.Unmarshal([]byte(txt), &snap); err != nil {
			return snap, err
		}
		return snap, nil
	}
	return snap, errors.New("missing TwoPhaseThresholdSnapshot in MCP result")
}
