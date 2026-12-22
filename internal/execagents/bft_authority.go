package execagents

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	bftAuthorityAgentName  = "bft-authority-node"
	bftStateSchemaVersion  = 1
	bftIdentityFileName    = "identity.json"
	bftSafeNodeStateFile   = "safenode_state.json"
	bftSafeNodeWALFile     = "safenode.wal"
	bftStateDomain         = "nectere/bft-safenode-state/v1\x00"
	bftWALDomain           = "nectere/bft-safenode-wal/v1\x00"
	bftIdentityDomain      = "nectere/bft-authority-id/v1\x00"
	envBFTAuthorityState   = "NECTERE_BFT_STATE_DIR"
	defaultBFTCheckpointKd = "certified"
)

// BFTAuthorityStatusResponse mirrors GET /api/swarms/{id}/authority/status (bb-1-31818eea).
type BFTAuthorityStatusResponse struct {
	SwarmID          string                     `json:"swarm_id"`
	ConsensusMode    string                     `json:"consensus_mode"`
	AuthorityMembers []string                   `json:"authority_members"`
	EpochHeight      uint64                     `json:"epoch_height"`
	EpochHead        string                     `json:"epoch_head"`
	StateRoot        string                     `json:"state_root"`
	CurrentView      uint64                     `json:"current_view"`
	LockedQC         *nex.QuorumCertificate     `json:"locked_qc,omitempty"`
	PendingPrepareQC *nex.QuorumCertificate     `json:"pending_prepare_qc,omitempty"`
	PendingProposal  *nex.ConsensusProposal     `json:"pending_proposal,omitempty"`
	Equivocations    []nex.EquivocationEvidence `json:"equivocations,omitempty"`
	ClusterID        string                     `json:"cluster_id,omitempty"`
	Authorities      *nex.AuthoritySet          `json:"authorities,omitempty"`
	QuorumSize       int                        `json:"quorum_size,omitempty"`
	Leader           *nex.AuthorityMember       `json:"leader,omitempty"`
}

// BFTAuthorityProposalRequest mirrors POST /api/swarms/{id}/authority/proposal (bb-1-31818eea).
type BFTAuthorityProposalRequest struct {
	Action     string                 `json:"action"`
	Proposal   *nex.ConsensusProposal `json:"proposal,omitempty"`
	Checkpoint *nex.CheckpointPayload `json:"checkpoint,omitempty"`
	View       uint64                 `json:"view,omitempty"`
}

// BFTAuthorityProposalResponse mirrors the response of POST /api/swarms/{id}/authority/proposal.
type BFTAuthorityProposalResponse struct {
	OK          bool                   `json:"ok"`
	Proposal    *nex.ConsensusProposal `json:"proposal,omitempty"`
	EpochHeight uint64                 `json:"epoch_height"`
	EpochHead   string                 `json:"epoch_head"`
}

// BFTAuthorityVoteRequest mirrors POST /api/swarms/{id}/authority/vote (bb-1-31818eea).
type BFTAuthorityVoteRequest struct {
	Action    string                 `json:"action"`
	Vote      *nex.ConsensusVote     `json:"vote,omitempty"`
	PrepareQC *nex.QuorumCertificate `json:"prepare_qc,omitempty"`
}

// BFTAuthorityVoteResponse mirrors the response of POST /api/swarms/{id}/authority/vote.
type BFTAuthorityVoteResponse struct {
	OK            bool                       `json:"ok"`
	QC            *nex.QuorumCertificate     `json:"qc,omitempty"`
	Committed     bool                       `json:"committed"`
	EpochCommit   *nex.EpochCommit           `json:"epoch_commit,omitempty"`
	Equivocations []nex.EquivocationEvidence `json:"equivocations,omitempty"`
}

// BFTAuthorityViewChangeRequest mirrors POST /api/swarms/{id}/authority/view-change (bb-1-31818eea).
type BFTAuthorityViewChangeRequest struct {
	Vote    *nex.ViewChangeVote `json:"vote,omitempty"`
	Advance bool                `json:"advance,omitempty"`
}

// BFTAuthorityViewChangeResponse mirrors the response of POST /api/swarms/{id}/authority/view-change.
type BFTAuthorityViewChangeResponse struct {
	OK       bool                   `json:"ok"`
	NewView  uint64                 `json:"new_view"`
	Advanced bool                   `json:"advanced"`
	LockedQC *nex.QuorumCertificate `json:"locked_qc,omitempty"`
}

// BFTAuthorityCheckpointRequest mirrors POST /api/swarms/{id}/authority/checkpoint (bb-1-31818eea).
type BFTAuthorityCheckpointRequest struct {
	Kind        string                   `json:"kind"`
	TaskName    string                   `json:"task_name,omitempty"`
	GateID      string                   `json:"gate_id,omitempty"`
	Checkpoint  *nex.CertifiedCheckpoint `json:"checkpoint,omitempty"`
	EpochCommit *nex.EpochCommit         `json:"epoch_commit,omitempty"`
}

// BFTAuthorityCheckpointResponse mirrors the response of POST /api/swarms/{id}/authority/checkpoint.
type BFTAuthorityCheckpointResponse struct {
	OK          bool   `json:"ok"`
	EpochHeight uint64 `json:"epoch_height"`
	EpochHead   string `json:"epoch_head"`
	StateRoot   string `json:"state_root"`
}

// BFTAuthorityInput configures one deterministic turn of bft-authority-node.
type BFTAuthorityInput struct {
	SwarmID             string                   `json:"swarm_id,omitempty"`
	ClusterID           string                   `json:"cluster_id,omitempty"`
	ConsensusMode       string                   `json:"consensus_mode,omitempty"`
	NowUTC              string                   `json:"now_utc,omitempty"`
	Action              string                   `json:"action,omitempty"`
	StateDir            string                   `json:"state_dir,omitempty"`
	RequirePersistence  bool                     `json:"require_persistence,omitempty"`
	AuthorityID         string                   `json:"authority_id,omitempty"`
	Identity            *nex.Identity            `json:"identity,omitempty"`
	PrivateKeyHex       string                   `json:"private_key_hex,omitempty"`
	PrivateKeyBase64    string                   `json:"private_key_base64,omitempty"`
	KeyFile             string                   `json:"key_file,omitempty"`
	GenerateIdentity    bool                     `json:"generate_identity,omitempty"`
	AuthoritySet        *nex.AuthoritySet        `json:"authority_set,omitempty"`
	AuthorityMembers    []nex.AuthorityMember    `json:"authority_members,omitempty"`
	AuthorityPublics    []nex.Public             `json:"authority_publics,omitempty"`
	InitialView         uint64                   `json:"initial_view,omitempty"`
	Proposal            *nex.ConsensusProposal   `json:"proposal,omitempty"`
	Checkpoint          *nex.CheckpointPayload   `json:"checkpoint,omitempty"`
	StateRoot           string                   `json:"state_root,omitempty"`
	PayloadHash         string                   `json:"payload_hash,omitempty"`
	LockedOnly          bool                     `json:"locked_only,omitempty"`
	PrepareQC           *nex.QuorumCertificate   `json:"prepare_qc,omitempty"`
	EpochCommit         *nex.EpochCommit         `json:"epoch_commit,omitempty"`
	CertifiedCheckpoint *nex.CertifiedCheckpoint `json:"certified_checkpoint,omitempty"`
	CheckpointKind      string                   `json:"checkpoint_kind,omitempty"`
	TaskName            string                   `json:"task_name,omitempty"`
	GateID              string                   `json:"gate_id,omitempty"`
	View                uint64                   `json:"view,omitempty"`
	NewView             uint64                   `json:"new_view,omitempty"`
	AdvanceView         bool                     `json:"advance_view,omitempty"`
	ObserveProposals    []nex.ConsensusProposal  `json:"observe_proposals,omitempty"`
	ObserveVotes        []nex.ConsensusVote      `json:"observe_votes,omitempty"`
	ObserveQCs          []nex.QuorumCertificate  `json:"observe_qcs,omitempty"`
	ObserveCommits      []nex.EpochCommit        `json:"observe_commits,omitempty"`
	FetchFromSidecar    *bool                    `json:"fetch_from_sidecar,omitempty"`
	SubmitToSidecar     *bool                    `json:"submit_to_sidecar,omitempty"`
	EmitHazards         *bool                    `json:"emit_hazards,omitempty"`
	Park                *bool                    `json:"park,omitempty"`
	WakeMode            string                   `json:"wake_mode,omitempty"`
}

// BFTPersistentSafeNodeState is the 0600 JSON snapshot stored inside the 0700 SafeNode directory.
type BFTPersistentSafeNodeState struct {
	Version          int                        `json:"version"`
	ClusterID        string                     `json:"cluster_id"`
	Mode             nex.QuorumMode             `json:"mode"`
	AuthorityID      string                     `json:"authority_id"`
	Authorities      nex.AuthoritySet           `json:"authorities"`
	InitialView      uint64                     `json:"initial_view,omitempty"`
	HighestVotedView uint64                     `json:"highest_voted_view"`
	CommittedHeight  uint64                     `json:"committed_height"`
	HeadCommitHash   string                     `json:"head_commit_hash"`
	LockedQC         *nex.QuorumCertificate     `json:"locked_qc,omitempty"`
	PreparedVotes    []nex.ConsensusVote        `json:"prepare_votes,omitempty"`
	CommitVotes      []nex.ConsensusVote        `json:"commit_votes,omitempty"`
	ViewChangeVotes  []nex.ViewChangeVote       `json:"view_change_votes,omitempty"`
	SignedProposals  []nex.ConsensusProposal    `json:"signed_proposals,omitempty"`
	ObservedCommits  []nex.EpochCommit          `json:"observed_commits,omitempty"`
	Equivocations    []nex.EquivocationEvidence `json:"equivocations,omitempty"`
	EmittedHazardIDs []string                   `json:"emitted_hazard_ids,omitempty"`
	LastWALSeq       uint64                     `json:"last_wal_seq"`
	StateDigest      string                     `json:"state_digest"`
	UpdatedAtUTC     string                     `json:"updated_at_utc,omitempty"`
}

// BFTAuthorityReport is the key-free structured output emitted on every bft-authority-node turn.
type BFTAuthorityReport struct {
	SwarmID             string                          `json:"swarm_id,omitempty"`
	ClusterID           string                          `json:"cluster_id,omitempty"`
	ConsensusMode       nex.QuorumMode                  `json:"consensus_mode,omitempty"`
	AuthorityID         string                          `json:"authority_id,omitempty"`
	Action              string                          `json:"action"`
	Persistent          bool                            `json:"persistent"`
	StateDir            string                          `json:"state_dir,omitempty"`
	HighestVotedView    uint64                          `json:"highest_voted_view"`
	CommittedHeight     uint64                          `json:"committed_height"`
	HeadCommitHash      string                          `json:"head_commit_hash,omitempty"`
	LockedQC            *nex.QuorumCertificate          `json:"locked_qc,omitempty"`
	PrepareVotesCount   int                             `json:"prepare_votes_count"`
	CommitVotesCount    int                             `json:"commit_votes_count"`
	ViewChangeCount     int                             `json:"view_change_count"`
	WALSeq              uint64                          `json:"wal_seq,omitempty"`
	Status              *BFTAuthorityStatusResponse     `json:"status,omitempty"`
	SignedProposal      *nex.ConsensusProposal          `json:"signed_proposal,omitempty"`
	SignedVote          *nex.ConsensusVote              `json:"signed_vote,omitempty"`
	SignedViewChange    *nex.ViewChangeVote             `json:"signed_view_change,omitempty"`
	FormedQC            *nex.QuorumCertificate          `json:"formed_qc,omitempty"`
	EpochCommit         *nex.EpochCommit                `json:"epoch_commit,omitempty"`
	ProposalResp        *BFTAuthorityProposalResponse   `json:"proposal_resp,omitempty"`
	VoteResp            *BFTAuthorityVoteResponse       `json:"vote_resp,omitempty"`
	ViewChangeResp      *BFTAuthorityViewChangeResponse `json:"view_change_resp,omitempty"`
	CheckpointResp      *BFTAuthorityCheckpointResponse `json:"checkpoint_resp,omitempty"`
	Equivocations       []nex.EquivocationEvidence      `json:"equivocations,omitempty"`
	NewEquivocations    int                             `json:"new_equivocations,omitempty"`
	HazardsEmitted      int                             `json:"hazards_emitted,omitempty"`
	HazardEmissionError string                          `json:"hazard_emission_error,omitempty"`
	Parked              bool                            `json:"parked,omitempty"`
	ParkDetail          string                          `json:"park_detail,omitempty"`
	RefusalReason       string                          `json:"refusal_reason,omitempty"`
}

type persistedAuthorityIdentity struct {
	Version       int           `json:"version"`
	AuthorityID   string        `json:"authority_id"`
	PublicKeyHex  string        `json:"public_key_hex"`
	Identity      *nex.Identity `json:"identity,omitempty"`
	SigningKeyHex string        `json:"signing_key_hex,omitempty"`
	Digest        string        `json:"digest"`
}

type bftWALRecord struct {
	Seq          uint64                    `json:"seq"`
	Op           string                    `json:"op"`
	ClusterID    string                    `json:"cluster_id,omitempty"`
	Mode         nex.QuorumMode            `json:"mode,omitempty"`
	AuthorityID  string                    `json:"authority_id,omitempty"`
	Authorities  *nex.AuthoritySet         `json:"authorities,omitempty"`
	InitialView  uint64                    `json:"initial_view,omitempty"`
	Proposal     *nex.ConsensusProposal    `json:"proposal,omitempty"`
	PrepareQC    *nex.QuorumCertificate    `json:"prepare_qc,omitempty"`
	Vote         *nex.ConsensusVote        `json:"vote,omitempty"`
	ViewChange   *nex.ViewChangeVote       `json:"view_change,omitempty"`
	Commit       *nex.EpochCommit          `json:"commit,omitempty"`
	QC           *nex.QuorumCertificate    `json:"qc,omitempty"`
	Evidence     *nex.EquivocationEvidence `json:"evidence,omitempty"`
	NewView      uint64                    `json:"new_view,omitempty"`
	TimestampUTC string                    `json:"timestamp_utc,omitempty"`
	Digest       string                    `json:"digest"`
}

type bftAuthorityRuntime struct {
	stateDir       string
	persistent     bool
	clusterID      string
	mode           nex.QuorumMode
	authorities    nex.AuthoritySet
	initialView    uint64
	authorityID    string
	privKey        ed25519.PrivateKey
	signer         *nex.AuthoritySigner
	detector       *nex.EquivocationDetector
	state          BFTPersistentSafeNodeState
	walSeq         uint64
	preparedSlots  map[string]nex.ConsensusVote
	commitSlots    map[string]nex.ConsensusVote
	seenEquiv      map[string]nex.EquivocationEvidence
	emittedHazards map[string]bool
	commitsByH     map[uint64][]nex.EpochCommit
}

// BFTAuthorityEngine implements the Tier-2 Style #3 zero-token "bft-authority-node" engine.
// It holds ONE authority's isolated Ed25519 nex.AuthoritySigner + persistent 0700 SafeNode
// lock state + inline nex.EquivocationDetector, and never exports private key material.
type BFTAuthorityEngine struct {
	mu              sync.Mutex
	defaultStateDir string
	getenv          func(string) string
	now             func() time.Time
	rt              *bftAuthorityRuntime
}

// NewBFTAuthorityEngine constructs a zero-token Style #3 bft-authority-node engine.
func NewBFTAuthorityEngine() *BFTAuthorityEngine {
	return &BFTAuthorityEngine{
		getenv: os.Getenv,
		now:    func() time.Time { return time.Now().UTC() },
	}
}

// NewBFTAuthorityEngineWithStateDir constructs a bft-authority-node bound to stateDir (0700).
func NewBFTAuthorityEngineWithStateDir(stateDir string) *BFTAuthorityEngine {
	e := NewBFTAuthorityEngine()
	e.defaultStateDir = strings.TrimSpace(stateDir)
	return e
}

func (e *BFTAuthorityEngine) Name() string { return bftAuthorityAgentName }
func (e *BFTAuthorityEngine) Capabilities() []string {
	return []string{
		"bft_authority_signer",
		"safenode_lock_state",
		"equivocation_detection",
		"view_change_quorum",
		"checkpoint_anchor",
		"persistent_wal_0700",
		"nex_wait",
	}
}

func (e *BFTAuthorityEngine) HandleTurn(ctx context.Context, client SidecarClient, auth activeconv.ExecAuthEnvelope, req TurnRequest) (TurnResponse, error) {
	in, now, errResp, err := parseTurnAndNow(req, bftAuthorityAgentName, e.now, func(p *BFTAuthorityInput) string { return p.NowUTC })
	if err != nil {
		return errResp, err
	}
	swarmID := firstNonEmpty(in.SwarmID, req.SwarmID, auth.SwarmID)
	action := normalizeBFTAction(in.Action, in)
	emitHazards := derefOr(in.EmitHazards, true)
	shouldPark := derefOr(in.Park, req.Park) || action == "park"

	// Park-only fast path if no BFT inputs are required and runtime is optional.
	if action == "park" {
		if client == nil {
			return failClosed(bftAuthorityAgentName, "sidecar client required to park via nex_wait")
		}
		rep := e.snapshotReport(swarmID, "park")
		detail, err := parkViaNexWait(ctx, client, swarmID, in.WakeMode)
		if err != nil {
			return TurnResponse{Action: "park_failed", Summary: fmt.Sprintf("bft-authority-node park failed: %v", err), Data: rep, MCPCalls: 1}, err
		}
		rep.Parked, rep.ParkDetail = true, detail
		return TurnResponse{
			Action:   "parked",
			Summary:  fmt.Sprintf("bft-authority-node parked via nex_wait (%s)", firstNonEmpty(swarmID, "all")),
			Data:     rep,
			MCPCalls: 1,
		}, nil
	}

	var prefetchedStatus *BFTAuthorityStatusResponse
	if client != nil && swarmID != "" && (action == "status" || action == "sync" || action == "step" || derefOr(in.FetchFromSidecar, false) || !e.hasClusterBootstrap(in, swarmID, req.Meta, auth)) {
		if st, sErr := fetchBFTAuthorityStatus(ctx, client, swarmID); sErr == nil {
			prefetchedStatus = st
		} else if action == "status" || action == "sync" || action == "step" {
			return TurnResponse{Action: "status_failed", Summary: fmt.Sprintf("bft-authority-node GET authority/status failed: %v", sErr)}, sErr
		}
	}

	if err := e.ensureInitialized(in, swarmID, req.Meta, auth, prefetchedStatus, now); err != nil {
		return failClosed(bftAuthorityAgentName, err.Error())
	}

	mcpCalls := 0
	var newHazards []nex.EquivocationEvidence
	var hazardErr error

	// Helper to emit any new equivocation hazards immediately via nex_blackboard_put.
	flushHazards := func(rep *BFTAuthorityReport) {
		if len(newHazards) == 0 {
			return
		}
		rep.NewEquivocations += len(newHazards)
		if emitHazards && client != nil && swarmID != "" {
			emitted, firstErr := e.emitNewHazards(ctx, client, swarmID, newHazards, &mcpCalls)
			rep.HazardsEmitted += emitted
			if firstErr != nil && rep.HazardEmissionError == "" {
				rep.HazardEmissionError = firstErr.Error()
				hazardErr = firstErr
			}
		}
		newHazards = nil
	}

	var rep BFTAuthorityReport
	var turnAction string
	var opErr error

	if prefetchedStatus != nil {
		evs, obsErr := e.observeStatusLocked(prefetchedStatus, now)
		newHazards = append(newHazards, evs...)
		if obsErr != nil && action == "status" {
			opErr = obsErr
		}
	}

	switch action {
	case "init", "status", "sync":
		turnAction = action
		rep = e.snapshotReport(swarmID, turnAction)
		rep.Status = prefetchedStatus
		flushHazards(&rep)
		if len(rep.Equivocations) > 0 && turnAction == "status" && rep.NewEquivocations > 0 {
			turnAction = "equivocation_detected"
			rep.Action = turnAction
		}
		if opErr != nil {
			return TurnResponse{Action: "error", Summary: opErr.Error(), Data: rep, MCPCalls: mcpCalls}, opErr
		}

	case "propose":
		rep, turnAction, newHazards, opErr = e.handlePropose(ctx, client, swarmID, in, prefetchedStatus, now, newHazards)
		flushHazards(&rep)

	case "vote_prepare":
		rep, turnAction, newHazards, opErr = e.handleVotePrepare(ctx, client, swarmID, in, prefetchedStatus, now, newHazards)
		flushHazards(&rep)

	case "vote_commit":
		rep, turnAction, newHazards, opErr = e.handleVoteCommit(ctx, client, swarmID, in, prefetchedStatus, now, newHazards)
		flushHazards(&rep)

	case "submit_prepare_qc":
		rep, turnAction, newHazards, opErr = e.handleSubmitPrepareQC(ctx, client, swarmID, in, now, newHazards)
		flushHazards(&rep)

	case "view_change":
		rep, turnAction, newHazards, opErr = e.handleViewChange(ctx, client, swarmID, in, now, newHazards)
		flushHazards(&rep)

	case "observe_commit":
		rep, turnAction, newHazards, opErr = e.handleObserveCommit(in, now, newHazards)
		flushHazards(&rep)

	case "observe":
		rep, turnAction, newHazards, opErr = e.handleObserveBatch(swarmID, in, now, newHazards)
		flushHazards(&rep)

	case "checkpoint":
		rep, turnAction, newHazards, opErr = e.handleCheckpoint(ctx, client, swarmID, in, now, newHazards)
		flushHazards(&rep)

	case "step":
		rep, turnAction, newHazards, opErr = e.handleStep(ctx, client, swarmID, in, prefetchedStatus, now, newHazards)
		flushHazards(&rep)

	default:
		return failClosed(bftAuthorityAgentName, fmt.Sprintf("unsupported action %q", in.Action))
	}

	if opErr != nil {
		if hazardErr != nil && !errors.Is(opErr, hazardErr) {
			opErr = fmt.Errorf("%w (hazard_emit: %v)", opErr, hazardErr)
		}
		return TurnResponse{
			Action:   turnAction,
			Summary:  fmt.Sprintf("bft-authority-node %s: %v", turnAction, opErr),
			Data:     rep,
			MCPCalls: mcpCalls,
		}, opErr
	}

	if shouldPark {
		if client == nil {
			return TurnResponse{Action: "park_failed", Summary: "sidecar client required to park via nex_wait", Data: rep, MCPCalls: mcpCalls}, errors.New("bft-authority-node: sidecar client required for nex_wait")
		}
		detail, pErr := parkViaNexWait(ctx, client, swarmID, in.WakeMode)
		mcpCalls++
		if pErr != nil {
			return TurnResponse{Action: "park_failed", Summary: fmt.Sprintf("bft-authority-node %s ok but nex_wait failed: %v", turnAction, pErr), Data: rep, MCPCalls: mcpCalls}, pErr
		}
		rep.Parked, rep.ParkDetail = true, detail
	}

	return TurnResponse{
		Action:   turnAction,
		Summary:  formatBFTSummary(rep),
		Data:     rep,
		MCPCalls: mcpCalls,
	}, nil
}

func (e *BFTAuthorityEngine) hasClusterBootstrap(in BFTAuthorityInput, swarmID string, meta map[string]string, auth activeconv.ExecAuthEnvelope) bool {
	e.mu.Lock()
	rt := e.rt
	e.mu.Unlock()
	if rt != nil {
		return true
	}
	if in.AuthoritySet != nil || len(in.AuthorityMembers) > 0 || len(in.AuthorityPublics) > 0 {
		return true
	}
	if sd := e.resolveStateDir(in, swarmID, auth, meta, ""); sd != "" && fileExistsRegular(filepath.Join(sd, bftSafeNodeWALFile)) {
		return true
	}
	return false
}

func normalizeBFTAction(raw string, in BFTAuthorityInput) string {
	switch a := strings.ToLower(strings.TrimSpace(raw)); a {
	case "":
		switch {
		case len(in.ObserveProposals) > 0 || len(in.ObserveVotes) > 0 || len(in.ObserveQCs) > 0 || len(in.ObserveCommits) > 0:
			return "observe"
		case in.NewView > 0:
			return "view_change"
		case in.CertifiedCheckpoint != nil || in.CheckpointKind != "":
			return "checkpoint"
		case in.PrepareQC != nil:
			return "vote_commit"
		case in.Proposal != nil:
			return "vote_prepare"
		case in.EpochCommit != nil:
			return "observe_commit"
		case in.Park != nil && *in.Park && in.SwarmID == "" && in.StateDir == "" && in.Identity == nil:
			return "park"
		default:
			return "status"
		}
	case "prepare", "vote_prepare":
		return "vote_prepare"
	case "commit", "vote_commit":
		return "vote_commit"
	case "view-change", "view_change", "viewchange":
		return "view_change"
	case "init", "status", "sync", "step", "propose", "submit_prepare_qc", "observe_commit", "observe", "checkpoint", "park":
		return a
	default:
		return a
	}
}

func normalizeBFTQuorumMode(raw string) (nex.QuorumMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "bft", "hotstuff", string(nex.QuorumBFT):
		return nex.QuorumBFT, nil
	case "majority", "raft", string(nex.QuorumMajority):
		return nex.QuorumMajority, nil
	default:
		return "", fmt.Errorf("unsupported consensus_mode %q (want %q or %q)", raw, nex.QuorumBFT, nex.QuorumMajority)
	}
}

func (e *BFTAuthorityEngine) resolveStateDir(in BFTAuthorityInput, swarmID string, auth activeconv.ExecAuthEnvelope, meta map[string]string, activeStateDir string) string {
	if d := firstNonEmpty(in.StateDir, meta["state_dir"], e.defaultStateDir, e.getenv(envBFTAuthorityState)); d != "" {
		return filepath.Clean(d)
	}
	if activeStateDir != "" {
		return activeStateDir
	}
	// Only auto-persist under PLUGIN_DATA when launched as an authenticated Style #3 daemon subprocess.
	if e.getenv(activeconv.EnvExecAuthEnvelope) != "" || e.getenv(activeconv.EnvExecToken) != "" {
		if pd := strings.TrimSpace(e.getenv("PLUGIN_DATA")); pd != "" {
			sw := sanitizePathSegment(firstNonEmpty(swarmID, "default"))
			mem := sanitizePathSegment(firstNonEmpty(in.AuthorityID, auth.MemberName, "authority"))
			return filepath.Join(pd, "bft_authority", sw, mem)
		}
	}
	return ""
}

func sanitizePathSegment(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return "default"
	}
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	out := strings.Trim(b.String(), ".")
	if out == "" {
		return "default"
	}
	return out
}

func (e *BFTAuthorityEngine) snapshotReport(swarmID, action string) BFTAuthorityReport {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.snapshotReportLocked(swarmID, action)
}

func (e *BFTAuthorityEngine) snapshotReportLocked(swarmID, action string) BFTAuthorityReport {
	if e.rt == nil {
		return BFTAuthorityReport{SwarmID: swarmID, Action: action}
	}
	rt := e.rt
	rep := BFTAuthorityReport{
		SwarmID:           swarmID,
		ClusterID:         rt.clusterID,
		ConsensusMode:     rt.mode,
		AuthorityID:       rt.authorityID,
		Action:            action,
		Persistent:        rt.persistent,
		StateDir:          rt.stateDir,
		HighestVotedView:  rt.signer.HighestView(),
		CommittedHeight:   rt.signer.CommittedHeight(),
		HeadCommitHash:    rt.headCommitHashLocked(),
		PrepareVotesCount: len(rt.state.PreparedVotes),
		CommitVotesCount:  len(rt.state.CommitVotes),
		ViewChangeCount:   len(rt.state.ViewChangeVotes),
		WALSeq:            rt.walSeq,
		Equivocations:     rt.allEquivocationsLocked(),
	}
	if qc, ok := rt.signer.LockedQC(); ok {
		rep.LockedQC = &qc
	}
	return rep
}

func fetchBFTAuthorityStatus(ctx context.Context, client SidecarClient, swarmID string) (*BFTAuthorityStatusResponse, error) {
	var resp BFTAuthorityStatusResponse
	path := "/api/swarms/" + url.PathEscape(swarmID) + "/authority/status"
	if err := client.GetJSON(ctx, path, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func parkViaNexWait(ctx context.Context, client SidecarClient, swarmID, wakeMode string) (string, error) {
	args := map[string]any{"wake_mode": firstNonEmpty(strings.TrimSpace(wakeMode), "mentions")}
	setIfNonEmpty(args, "swarm_id", swarmID)
	res, err := client.CallMCP(ctx, "nex_wait", args)
	if err != nil {
		return "", err
	}
	return truncateString(res.FirstText(), 512), nil
}

func classifyRefusalAction(err error) string {
	switch {
	case errors.Is(err, nex.ErrSafetyLockViolation):
		return "refused_safety_violation"
	case errors.Is(err, nex.ErrEquivocation):
		return "refused_equivocation"
	case errors.Is(err, nex.ErrStaleView):
		return "refused_stale_view"
	case errors.Is(err, nex.ErrStaleHeight), errors.Is(err, nex.ErrPrevCommitMismatch):
		return "refused_stale_height"
	default:
		return "refused"
	}
}

func formatEquivocationHazardBody(ev nex.EquivocationEvidence, clusterID string) string {
	return fmt.Sprintf("cluster=%s kind=%s authority=%s view=%d height=%d proof_hash=%s",
		firstNonEmpty(clusterID, ev.ClusterID), ev.Kind, ev.AuthorityID, ev.View, ev.Height, ev.ProofHash)
}

func formatBFTSummary(rep BFTAuthorityReport) string {
	return fmt.Sprintf("bft-authority-node %s (authority=%s cluster=%s view=%d height=%d locked=%v equiv=%d hazards=%d parked=%v)",
		rep.Action, shortHex(rep.AuthorityID), firstNonEmpty(rep.ClusterID, "-"),
		rep.HighestVotedView, rep.CommittedHeight, rep.LockedQC != nil,
		len(rep.Equivocations), rep.HazardsEmitted, rep.Parked)
}
