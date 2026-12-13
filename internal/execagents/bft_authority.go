package execagents

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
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
	Version           int                        `json:"version"`
	ClusterID         string                     `json:"cluster_id"`
	Mode              nex.QuorumMode             `json:"mode"`
	AuthorityID       string                     `json:"authority_id"`
	Authorities       nex.AuthoritySet           `json:"authorities"`
	InitialView       uint64                     `json:"initial_view,omitempty"`
	HighestVotedView  uint64                     `json:"highest_voted_view"`
	CommittedHeight   uint64                     `json:"committed_height"`
	HeadCommitHash    string                     `json:"head_commit_hash"`
	LockedQC          *nex.QuorumCertificate     `json:"locked_qc,omitempty"`
	PreparedVotes     []nex.ConsensusVote        `json:"prepare_votes,omitempty"`
	CommitVotes       []nex.ConsensusVote        `json:"commit_votes,omitempty"`
	ViewChangeVotes   []nex.ViewChangeVote       `json:"view_change_votes,omitempty"`
	SignedProposals   []nex.ConsensusProposal    `json:"signed_proposals,omitempty"`
	ObservedCommits   []nex.EpochCommit          `json:"observed_commits,omitempty"`
	Equivocations     []nex.EquivocationEvidence `json:"equivocations,omitempty"`
	EmittedHazardIDs  []string                   `json:"emitted_hazard_ids,omitempty"`
	LastWALSeq        uint64                     `json:"last_wal_seq"`
	StateDigest       string                     `json:"state_digest"`
	UpdatedAtUTC      string                     `json:"updated_at_utc,omitempty"`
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

func (e *BFTAuthorityEngine) ensureInitialized(
	in BFTAuthorityInput,
	swarmID string,
	meta map[string]string,
	auth activeconv.ExecAuthEnvelope,
	status *BFTAuthorityStatusResponse,
	now time.Time,
) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	activeDir := ""
	if e.rt != nil {
		activeDir = e.rt.stateDir
	}
	stateDir := e.resolveStateDir(in, swarmID, auth, meta, activeDir)
	if in.RequirePersistence && stateDir == "" {
		return errors.New("state_dir required when require_persistence=true")
	}

	if e.rt == nil && stateDir != "" {
		loaded, hasDisk, err := loadBFTStateFromDisk(stateDir)
		if err != nil {
			return err
		}
		if hasDisk {
			if err := verifyInputsMatchLoaded(loaded, in, swarmID, status); err != nil {
				return err
			}
			e.rt = loaded
			return nil
		}
	}

	if e.rt != nil {
		if stateDir != "" && e.rt.stateDir != "" && filepath.Clean(stateDir) != filepath.Clean(e.rt.stateDir) {
			return fmt.Errorf("cannot switch authority state_dir from %q to %q", e.rt.stateDir, stateDir)
		}
		return verifyInputsMatchLoaded(e.rt, in, swarmID, status)
	}

	clusterID := resolveClusterID(in, swarmID, status)
	if clusterID == "" {
		return errors.New("cluster_id or swarm_id is required")
	}
	rawMode := firstNonEmpty(in.ConsensusMode)
	if rawMode == "" && status != nil {
		rawMode = status.ConsensusMode
	}
	mode, err := normalizeBFTQuorumMode(rawMode)
	if err != nil {
		return err
	}

	authSet, err := resolveBFTAuthoritySet(in, status)
	if err != nil {
		return err
	}

	idObj, privKey, authorityID, err := resolveSingleAuthorityKey(in, authSet, stateDir)
	if err != nil {
		return err
	}

	cfg := nex.AuthorityClusterConfig{
		ClusterID:   clusterID,
		Mode:        mode,
		Authorities: authSet,
		InitialView: in.InitialView,
	}
	signer, err := nex.NewAuthoritySigner(cfg, authorityID, privKey)
	if err != nil {
		return fmt.Errorf("init AuthoritySigner: %w", err)
	}
	detector, err := nex.NewEquivocationDetector(authSet)
	if err != nil {
		return fmt.Errorf("init EquivocationDetector: %w", err)
	}

	rt := &bftAuthorityRuntime{
		stateDir:       stateDir,
		persistent:     stateDir != "",
		clusterID:      clusterID,
		mode:           mode,
		authorities:    authSet.Clone(),
		initialView:    in.InitialView,
		authorityID:    authorityID,
		privKey:        slices.Clone(privKey),
		signer:         signer,
		detector:       detector,
		preparedSlots:  make(map[string]nex.ConsensusVote),
		commitSlots:    make(map[string]nex.ConsensusVote),
		seenEquiv:      make(map[string]nex.EquivocationEvidence),
		emittedHazards: make(map[string]bool),
		commitsByH:     make(map[uint64][]nex.EpochCommit),
		state: BFTPersistentSafeNodeState{
			Version:          bftStateSchemaVersion,
			ClusterID:        clusterID,
			Mode:             mode,
			AuthorityID:      authorityID,
			Authorities:      authSet.Clone(),
			InitialView:      in.InitialView,
			HighestVotedView: signer.HighestView(),
			CommittedHeight:  0,
			HeadCommitHash:   nex.GenesisEpochPrevCommitHash,
		},
	}

	if rt.persistent {
		if err := initBFTPersistenceDir(stateDir, idObj, authorityID, privKey); err != nil {
			return err
		}
		if err := rt.persistRecordLocked(bftWALRecord{
			Op:           "init",
			ClusterID:    clusterID,
			Mode:         mode,
			AuthorityID:  authorityID,
			Authorities:  &authSet,
			InitialView:  in.InitialView,
			TimestampUTC: now.UTC().Format(time.RFC3339Nano),
		}, now); err != nil {
			return err
		}
	}

	e.rt = rt
	return nil
}

func verifyInputsMatchLoaded(rt *bftAuthorityRuntime, in BFTAuthorityInput, swarmID string, status *BFTAuthorityStatusResponse) error {
	if cid := strings.TrimSpace(in.ClusterID); cid != "" && cid != rt.clusterID {
		return fmt.Errorf("cluster_id mismatch %q != persisted %q", cid, rt.clusterID)
	}
	if status != nil && strings.TrimSpace(status.ClusterID) != "" && status.ClusterID != rt.clusterID {
		return fmt.Errorf("sidecar cluster_id mismatch %q != persisted %q", status.ClusterID, rt.clusterID)
	}
	if rawMode := strings.TrimSpace(in.ConsensusMode); rawMode != "" {
		m, err := normalizeBFTQuorumMode(rawMode)
		if err != nil {
			return err
		}
		if m != rt.mode {
			return fmt.Errorf("consensus_mode mismatch %q != persisted %q", m, rt.mode)
		}
	}
	if status != nil && strings.TrimSpace(status.ConsensusMode) != "" {
		if m, err := normalizeBFTQuorumMode(status.ConsensusMode); err == nil && m != rt.mode {
			return fmt.Errorf("sidecar consensus_mode mismatch %q != persisted %q", m, rt.mode)
		}
	}
	if aid := strings.TrimSpace(in.AuthorityID); aid != "" && aid != rt.authorityID {
		return fmt.Errorf("refusing multi-authority switch: %q != bound %q", aid, rt.authorityID)
	}
	if in.Identity != nil {
		pub, err := in.Identity.Public()
		if err != nil {
			return fmt.Errorf("invalid identity: %w", err)
		}
		if pub.ID() != rt.authorityID || !bytes.Equal(in.Identity.Signing, rt.privKey) {
			return fmt.Errorf("refusing key mismatch for isolated authority %q", rt.authorityID)
		}
	}
	if rawPriv := firstNonEmpty(in.PrivateKeyHex, in.PrivateKeyBase64); rawPriv != "" {
		priv, err := parseEd25519PrivateKey(in.PrivateKeyHex, in.PrivateKeyBase64)
		if err != nil {
			return err
		}
		if !bytes.Equal(priv, rt.privKey) {
			return fmt.Errorf("refusing private key mismatch for isolated authority %q", rt.authorityID)
		}
	}
	if kf := strings.TrimSpace(in.KeyFile); kf != "" {
		_, priv, id, err := loadIdentityFile(kf, rt.authorities, rt.authorityID)
		if err != nil {
			return err
		}
		if id != rt.authorityID || !bytes.Equal(priv, rt.privKey) {
			return fmt.Errorf("refusing key_file mismatch for isolated authority %q", rt.authorityID)
		}
	}
	if suppliedSet, err := resolveOptionalAuthoritySet(in, status); err != nil {
		return err
	} else if suppliedSet != nil {
		h1, _ := rt.authorities.Hash()
		h2, _ := suppliedSet.Hash()
		if h1 != h2 {
			return fmt.Errorf("authority_set hash mismatch %s != persisted %s", h2, h1)
		}
	}
	_ = swarmID
	return nil
}

func resolveClusterID(in BFTAuthorityInput, swarmID string, status *BFTAuthorityStatusResponse) string {
	if c := strings.TrimSpace(in.ClusterID); c != "" {
		return c
	}
	if status != nil && strings.TrimSpace(status.ClusterID) != "" {
		return strings.TrimSpace(status.ClusterID)
	}
	if sw := strings.TrimSpace(swarmID); sw != "" {
		return sanitizeClusterName(sw + "-authority")
	}
	return ""
}

func sanitizeClusterName(s string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(s) {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	return b.String()
}

func resolveOptionalAuthoritySet(in BFTAuthorityInput, status *BFTAuthorityStatusResponse) (*nex.AuthoritySet, error) {
	if in.AuthoritySet != nil && len(in.AuthoritySet.Members) > 0 {
		s, err := nex.NewAuthoritySet(in.AuthoritySet.Members)
		if err != nil {
			return nil, err
		}
		return &s, nil
	}
	if len(in.AuthorityMembers) > 0 {
		s, err := nex.NewAuthoritySet(in.AuthorityMembers)
		if err != nil {
			return nil, err
		}
		return &s, nil
	}
	if len(in.AuthorityPublics) > 0 {
		s, err := nex.NewAuthoritySetFromPublics(in.AuthorityPublics)
		if err != nil {
			return nil, err
		}
		return &s, nil
	}
	if status != nil && status.Authorities != nil && len(status.Authorities.Members) > 0 {
		s, err := nex.NewAuthoritySet(status.Authorities.Members)
		if err != nil {
			return nil, err
		}
		return &s, nil
	}
	return nil, nil
}

func resolveBFTAuthoritySet(in BFTAuthorityInput, status *BFTAuthorityStatusResponse) (nex.AuthoritySet, error) {
	s, err := resolveOptionalAuthoritySet(in, status)
	if err != nil {
		return nex.AuthoritySet{}, err
	}
	if s == nil {
		return nex.AuthoritySet{}, errors.New("authority_set, authority_members, or authority_publics is required")
	}
	return *s, nil
}

func resolveSingleAuthorityKey(in BFTAuthorityInput, set nex.AuthoritySet, stateDir string) (*nex.Identity, ed25519.PrivateKey, string, error) {
	if in.Identity != nil {
		pub, err := in.Identity.Public()
		if err != nil {
			return nil, nil, "", fmt.Errorf("invalid identity: %w", err)
		}
		id := pub.ID()
		if reqID := strings.TrimSpace(in.AuthorityID); reqID != "" && reqID != id {
			return nil, nil, "", fmt.Errorf("authority_id %q does not match identity public ID %q", reqID, id)
		}
		if !set.Contains(id) {
			return nil, nil, "", fmt.Errorf("identity %q is not in authority set", id)
		}
		cp := *in.Identity
		cp.Signing = slices.Clone(in.Identity.Signing)
		cp.Encryption = slices.Clone(in.Identity.Encryption)
		return &cp, ed25519.PrivateKey(slices.Clone(cp.Signing)), id, nil
	}
	if in.PrivateKeyHex != "" || in.PrivateKeyBase64 != "" {
		priv, err := parseEd25519PrivateKey(in.PrivateKeyHex, in.PrivateKeyBase64)
		if err != nil {
			return nil, nil, "", err
		}
		id, err := matchAuthorityIDForKey(set, priv, in.AuthorityID)
		if err != nil {
			return nil, nil, "", err
		}
		return nil, priv, id, nil
	}
	if kf := strings.TrimSpace(in.KeyFile); kf != "" {
		return loadIdentityFile(kf, set, in.AuthorityID)
	}
	if stateDir != "" {
		idPath := filepath.Join(stateDir, bftIdentityFileName)
		if _, err := os.Lstat(idPath); err == nil {
			return loadIdentityFile(idPath, set, in.AuthorityID)
		}
	}
	if in.GenerateIdentity {
		idObj, err := nex.NewIdentity()
		if err != nil {
			return nil, nil, "", fmt.Errorf("generate identity: %w", err)
		}
		pub, err := idObj.Public()
		if err != nil {
			return nil, nil, "", err
		}
		id := pub.ID()
		if !set.Contains(id) {
			return nil, nil, "", fmt.Errorf("generated identity %q is not in authority set", id)
		}
		return &idObj, ed25519.PrivateKey(slices.Clone(idObj.Signing)), id, nil
	}
	return nil, nil, "", errors.New("isolated authority key required (identity, private_key_hex/base64, or key_file)")
}

func parseEd25519PrivateKey(hexStr, b64Str string) (ed25519.PrivateKey, error) {
	var raw []byte
	var err error
	if h := strings.TrimSpace(hexStr); h != "" {
		raw, err = hex.DecodeString(h)
	} else if b := strings.TrimSpace(b64Str); b != "" {
		raw, err = base64.StdEncoding.DecodeString(b)
	} else {
		return nil, errors.New("empty private key")
	}
	if err != nil {
		return nil, fmt.Errorf("decode private key: %w", err)
	}
	switch len(raw) {
	case ed25519.SeedSize:
		return ed25519.NewKeyFromSeed(raw), nil
	case ed25519.PrivateKeySize:
		priv := ed25519.PrivateKey(raw)
		want := ed25519.NewKeyFromSeed(priv[:ed25519.SeedSize])
		if !bytes.Equal(want, priv) {
			return nil, errors.New("corrupt Ed25519 private key")
		}
		return priv, nil
	default:
		return nil, fmt.Errorf("invalid Ed25519 private key length %d", len(raw))
	}
}

func matchAuthorityIDForKey(set nex.AuthoritySet, priv ed25519.PrivateKey, requestedID string) (string, error) {
	pubBytes := priv.Public().(ed25519.PublicKey)
	if reqID := strings.TrimSpace(requestedID); reqID != "" {
		m, ok := set.Lookup(reqID)
		if !ok {
			return "", fmt.Errorf("%w: %q", nex.ErrUnknownAuthority, reqID)
		}
		if !bytes.Equal(m.PubKey, pubBytes) {
			return "", fmt.Errorf("%w: private key does not match authority %q", nex.ErrInvalidSignature, reqID)
		}
		return reqID, nil
	}
	for _, m := range set.Members {
		if bytes.Equal(m.PubKey, pubBytes) {
			return m.ID, nil
		}
	}
	return "", fmt.Errorf("%w: private key does not match any authority in set", nex.ErrUnknownAuthority)
}

func loadIdentityFile(path string, set nex.AuthoritySet, requestedID string) (*nex.Identity, ed25519.PrivateKey, string, error) {
	if err := validatePrivateFile(path); err != nil {
		return nil, nil, "", err
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, "", fmt.Errorf("read key file: %w", err)
	}
	var rec persistedAuthorityIdentity
	if err := json.Unmarshal(raw, &rec); err == nil && (rec.Identity != nil || rec.SigningKeyHex != "") {
		if rec.Digest != "" {
			want := computeIdentityDigest(rec)
			if rec.Digest != want {
				return nil, nil, "", errors.New("corrupt key file digest")
			}
		}
		if rec.Identity != nil {
			pub, err := rec.Identity.Public()
			if err != nil {
				return nil, nil, "", fmt.Errorf("key file invalid identity: %w", err)
			}
			id := pub.ID()
			if requestedID != "" && requestedID != id {
				return nil, nil, "", fmt.Errorf("authority_id mismatch %q != %q", requestedID, id)
			}
			if !set.Contains(id) {
				return nil, nil, "", fmt.Errorf("%w: %q", nex.ErrUnknownAuthority, id)
			}
			return rec.Identity, ed25519.PrivateKey(slices.Clone(rec.Identity.Signing)), id, nil
		}
		priv, err := parseEd25519PrivateKey(rec.SigningKeyHex, "")
		if err != nil {
			return nil, nil, "", err
		}
		id, err := matchAuthorityIDForKey(set, priv, firstNonEmpty(requestedID, rec.AuthorityID))
		if err != nil {
			return nil, nil, "", err
		}
		return nil, priv, id, nil
	}
	var direct nex.Identity
	if err := json.Unmarshal(raw, &direct); err == nil && len(direct.Signing) == ed25519.PrivateKeySize {
		pub, err := direct.Public()
		if err != nil {
			return nil, nil, "", fmt.Errorf("key file invalid identity: %w", err)
		}
		id := pub.ID()
		if requestedID != "" && requestedID != id {
			return nil, nil, "", fmt.Errorf("authority_id mismatch %q != %q", requestedID, id)
		}
		if !set.Contains(id) {
			return nil, nil, "", fmt.Errorf("%w: %q", nex.ErrUnknownAuthority, id)
		}
		return &direct, ed25519.PrivateKey(slices.Clone(direct.Signing)), id, nil
	}
	return nil, nil, "", errors.New("invalid authority key file format")
}

func validatePrivateDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("state_dir %q must be a private directory (not a symlink)", dir)
	}
	if info.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("state_dir %q has insecure permissions %04o (require 0700)", dir, info.Mode().Perm())
	}
	return nil
}

func validatePrivateFile(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return fmt.Errorf("file %q must be a regular non-symlink file", path)
	}
	if info.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("file %q has insecure permissions %04o (require 0600)", path, info.Mode().Perm())
	}
	return nil
}

func initBFTPersistenceDir(dir string, idObj *nex.Identity, authorityID string, priv ed25519.PrivateKey) error {
	if _, err := os.Lstat(dir); errors.Is(err, os.ErrNotExist) {
		if mkErr := os.MkdirAll(dir, 0o700); mkErr != nil {
			return fmt.Errorf("create state_dir: %w", mkErr)
		}
		if chErr := os.Chmod(dir, 0o700); chErr != nil {
			return fmt.Errorf("chmod state_dir 0700: %w", chErr)
		}
	}
	if err := validatePrivateDir(dir); err != nil {
		return err
	}
	idPath := filepath.Join(dir, bftIdentityFileName)
	if _, err := os.Lstat(idPath); err == nil {
		return validatePrivateFile(idPath)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	rec := persistedAuthorityIdentity{
		Version:      bftStateSchemaVersion,
		AuthorityID:  authorityID,
		PublicKeyHex: hex.EncodeToString(priv.Public().(ed25519.PublicKey)),
	}
	if idObj != nil {
		cp := *idObj
		cp.Signing = slices.Clone(idObj.Signing)
		cp.Encryption = slices.Clone(idObj.Encryption)
		rec.Identity = &cp
	} else {
		rec.SigningKeyHex = hex.EncodeToString(priv)
	}
	rec.Digest = computeIdentityDigest(rec)
	raw, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic0600(idPath, append(raw, '\n'))
}

func writeFileAtomic0600(path string, data []byte) error {
	dir := filepath.Dir(path)
	tmp, err := os.OpenFile(filepath.Join(dir, fmt.Sprintf(".%s.tmp.%d", filepath.Base(path), time.Now().UnixNano())), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmpName, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	cleanup = false
	return syncDirPath(dir)
}

func appendWALRecord0600(path string, rec bftWALRecord) error {
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return fmt.Errorf("wal %q must be a regular non-symlink file", path)
		}
		if info.Mode().Perm()&0o077 != 0 {
			return fmt.Errorf("wal %q has insecure permissions %04o", path, info.Mode().Perm())
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.Write(raw); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	return syncDirPath(filepath.Dir(path))
}

func syncDirPath(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func loadBFTStateFromDisk(stateDir string) (*bftAuthorityRuntime, bool, error) {
	if _, err := os.Lstat(stateDir); errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	} else if err != nil {
		return nil, false, err
	}
	if err := validatePrivateDir(stateDir); err != nil {
		return nil, false, err
	}

	walPath := filepath.Join(stateDir, bftSafeNodeWALFile)
	statePath := filepath.Join(stateDir, bftSafeNodeStateFile)
	idPath := filepath.Join(stateDir, bftIdentityFileName)

	hasWAL := fileExistsRegular(walPath)
	hasState := fileExistsRegular(statePath)
	hasID := fileExistsRegular(idPath)
	if !hasWAL && !hasState && !hasID {
		return nil, false, nil
	}

	var diskState *BFTPersistentSafeNodeState
	if hasState {
		if err := validatePrivateFile(statePath); err != nil {
			return nil, false, err
		}
		raw, err := os.ReadFile(statePath)
		if err != nil {
			return nil, false, fmt.Errorf("read safenode state: %w", err)
		}
		var st BFTPersistentSafeNodeState
		if err := json.Unmarshal(raw, &st); err != nil {
			return nil, false, fmt.Errorf("corrupt safenode state: %w", err)
		}
		if st.Version != bftStateSchemaVersion || st.StateDigest == "" || st.StateDigest != computeSafeNodeStateDigest(st) {
			return nil, false, errors.New("corrupt safenode state digest or version")
		}
		diskState = &st
	}

	var walRecords []bftWALRecord
	if hasWAL {
		if err := validatePrivateFile(walPath); err != nil {
			return nil, false, err
		}
		rawWAL, err := os.ReadFile(walPath)
		if err != nil {
			return nil, false, fmt.Errorf("read safenode WAL: %w", err)
		}
		lines := bytes.Split(rawWAL, []byte{'\n'})
		for idx, line := range lines {
			trimmed := bytes.TrimSpace(line)
			if len(trimmed) == 0 {
				continue
			}
			var rec bftWALRecord
			if err := json.Unmarshal(trimmed, &rec); err != nil {
				return nil, false, fmt.Errorf("corrupt WAL record line %d: %w", idx+1, err)
			}
			if rec.Seq != uint64(len(walRecords)+1) || rec.Digest == "" || rec.Digest != computeWALRecordDigest(rec) {
				return nil, false, fmt.Errorf("tampered or out-of-order WAL record at seq %d", rec.Seq)
			}
			walRecords = append(walRecords, rec)
		}
	}

	if diskState != nil && uint64(len(walRecords)) < diskState.LastWALSeq {
		return nil, false, fmt.Errorf("WAL rollback detected: wal_seq=%d < state.last_wal_seq=%d", len(walRecords), diskState.LastWALSeq)
	}
	if len(walRecords) == 0 {
		if diskState != nil {
			return nil, false, errors.New("safenode state exists without WAL journal")
		}
		return nil, false, nil
	}
	initRec := walRecords[0]
	if initRec.Op != "init" || initRec.Authorities == nil {
		return nil, false, errors.New("WAL missing init record")
	}
	if err := validatePrivateFile(idPath); err != nil {
		return nil, false, err
	}
	_, priv, authID, err := loadIdentityFile(idPath, *initRec.Authorities, initRec.AuthorityID)
	if err != nil {
		return nil, false, fmt.Errorf("load isolated authority identity: %w", err)
	}
	if initRec.AuthorityID != "" && initRec.AuthorityID != authID {
		return nil, false, fmt.Errorf("identity mismatch: %q != %q", authID, initRec.AuthorityID)
	}

	rt, err := replayWAL(stateDir, priv, walRecords)
	if err != nil {
		return nil, false, err
	}
	if diskState != nil {
		if err := verifyStateMatchesSnapshot(rt, *diskState); err != nil {
			return nil, false, err
		}
	}
	if diskState == nil || uint64(len(walRecords)) > diskState.LastWALSeq {
		if err := rt.writeSnapshotLocked(time.Now().UTC()); err != nil {
			return nil, false, err
		}
	}
	return rt, true, nil
}

func fileExistsRegular(path string) bool {
	info, err := os.Lstat(path)
	return err == nil && (info.Mode()&os.ModeSymlink != 0 || info.Mode().IsRegular())
}

func replayWAL(stateDir string, priv ed25519.PrivateKey, recs []bftWALRecord) (*bftAuthorityRuntime, error) {
	init := recs[0]
	authSet, err := nex.NewAuthoritySet(init.Authorities.Members)
	if err != nil {
		return nil, err
	}
	cfg := nex.AuthorityClusterConfig{
		ClusterID:   init.ClusterID,
		Mode:        init.Mode,
		Authorities: authSet,
		InitialView: init.InitialView,
	}
	signer, err := nex.NewAuthoritySigner(cfg, init.AuthorityID, priv)
	if err != nil {
		return nil, fmt.Errorf("replay init signer: %w", err)
	}
	detector, err := nex.NewEquivocationDetector(authSet)
	if err != nil {
		return nil, fmt.Errorf("replay init detector: %w", err)
	}

	rt := &bftAuthorityRuntime{
		stateDir:       stateDir,
		persistent:     true,
		clusterID:      init.ClusterID,
		mode:           init.Mode,
		authorities:    authSet.Clone(),
		initialView:    init.InitialView,
		authorityID:    init.AuthorityID,
		privKey:        slices.Clone(priv),
		signer:         signer,
		detector:       detector,
		walSeq:         uint64(len(recs)),
		preparedSlots:  make(map[string]nex.ConsensusVote),
		commitSlots:    make(map[string]nex.ConsensusVote),
		seenEquiv:      make(map[string]nex.EquivocationEvidence),
		emittedHazards: make(map[string]bool),
		commitsByH:     make(map[uint64][]nex.EpochCommit),
		state: BFTPersistentSafeNodeState{
			Version:         bftStateSchemaVersion,
			ClusterID:       init.ClusterID,
			Mode:            init.Mode,
			AuthorityID:     init.AuthorityID,
			Authorities:     authSet.Clone(),
			InitialView:     init.InitialView,
			CommittedHeight: 0,
			HeadCommitHash:  nex.GenesisEpochPrevCommitHash,
		},
	}

	for _, rec := range recs[1:] {
		if err := rt.applyWALRecordReplay(rec); err != nil {
			return nil, fmt.Errorf("replay WAL seq=%d (%s): %w", rec.Seq, rec.Op, err)
		}
	}
	rt.syncSnapshotFieldsLocked()
	return rt, nil
}

func (rt *bftAuthorityRuntime) applyWALRecordReplay(rec bftWALRecord) error {
	switch rec.Op {
	case "sign_proposal":
		if rec.Proposal == nil {
			return errors.New("missing proposal")
		}
		signed, err := rt.signer.SignProposal(*rec.Proposal)
		if err != nil {
			return err
		}
		rt.state.SignedProposals = append(rt.state.SignedProposals, signed.Clone())
		rt.observeProposalDirectLocked(signed)

	case "vote_prepare":
		if rec.Proposal == nil {
			return errors.New("missing proposal")
		}
		rt.observeProposalDirectLocked(*rec.Proposal)
		v, err := rt.signer.VotePrepare(*rec.Proposal)
		if err != nil {
			return err
		}
		rt.recordPreparedVoteLocked(v)
		rt.observeVoteDirectLocked(v)

	case "vote_commit":
		if rec.PrepareQC == nil {
			return errors.New("missing prepare_qc")
		}
		rt.observeQCDirectLocked(*rec.PrepareQC)
		v, err := rt.signer.VoteCommit(*rec.PrepareQC)
		if err != nil {
			return err
		}
		rt.recordCommitVoteLocked(v)
		rt.observeVoteDirectLocked(v)

	case "view_change":
		vc, err := rt.signer.SignViewChange(rec.NewView)
		if err != nil {
			return err
		}
		rt.state.ViewChangeVotes = append(rt.state.ViewChangeVotes, vc.Clone())

	case "observe_commit":
		if rec.Commit == nil {
			return errors.New("missing epoch_commit")
		}
		rt.observeCommitDirectLocked(*rec.Commit)
		if err := rt.signer.ObserveCommit(*rec.Commit); err != nil {
			return err
		}
		rt.state.ObservedCommits = append(rt.state.ObservedCommits, rec.Commit.Clone())

	case "observe_proposal":
		if rec.Proposal != nil {
			rt.observeProposalDirectLocked(*rec.Proposal)
		}
	case "observe_vote":
		if rec.Vote != nil {
			rt.observeVoteDirectLocked(*rec.Vote)
		}
	case "observe_qc":
		if rec.QC != nil {
			rt.observeQCDirectLocked(*rec.QC)
		}
	case "equivocation":
		if rec.Evidence != nil {
			rt.recordEquivocationEvidenceLocked(*rec.Evidence)
		}
	case "hazard_emitted":
		if rec.Evidence != nil && rec.Evidence.ProofHash != "" {
			rt.emittedHazards[rec.Evidence.ProofHash] = true
		}
	default:
		return fmt.Errorf("unknown WAL op %q", rec.Op)
	}
	return nil
}

func verifyStateMatchesSnapshot(rt *bftAuthorityRuntime, snap BFTPersistentSafeNodeState) error {
	if snap.ClusterID != rt.clusterID || snap.Mode != rt.mode || snap.AuthorityID != rt.authorityID {
		return errors.New("safenode snapshot metadata mismatch against WAL")
	}
	h1, _ := rt.authorities.Hash()
	h2, _ := snap.Authorities.Hash()
	if h1 != h2 {
		return errors.New("safenode snapshot authority set mismatch against WAL")
	}
	if rt.walSeq == snap.LastWALSeq {
		if rt.signer.HighestView() != snap.HighestVotedView || rt.signer.CommittedHeight() != snap.CommittedHeight {
			return fmt.Errorf("safenode snapshot monotonic state mismatch: wal=(v=%d,h=%d) snap=(v=%d,h=%d)",
				rt.signer.HighestView(), rt.signer.CommittedHeight(), snap.HighestVotedView, snap.CommittedHeight)
		}
		lqc, hasLQC := rt.signer.LockedQC()
		if hasLQC != (snap.LockedQC != nil) {
			return errors.New("safenode snapshot locked_qc presence mismatch against WAL")
		}
		if hasLQC && snap.LockedQC != nil {
			hA, _ := lqc.Hash()
			hB, _ := snap.LockedQC.Hash()
			if hA != hB {
				return errors.New("safenode snapshot locked_qc hash mismatch against WAL")
			}
		}
	}
	return nil
}

func (rt *bftAuthorityRuntime) persistRecordLocked(rec bftWALRecord, now time.Time) error {
	rt.syncSnapshotFieldsLocked()
	if !rt.persistent {
		return nil
	}
	nextSeq := rt.walSeq + 1
	rec.Seq = nextSeq
	normalizeWALRecordUTC(&rec)
	rec.Digest = computeWALRecordDigest(rec)
	if err := appendWALRecord0600(filepath.Join(rt.stateDir, bftSafeNodeWALFile), rec); err != nil {
		return err
	}
	rt.walSeq = nextSeq
	return rt.writeSnapshotLocked(now)
}

func (rt *bftAuthorityRuntime) syncSnapshotFieldsLocked() {
	rt.state.Version = bftStateSchemaVersion
	rt.state.ClusterID = rt.clusterID
	rt.state.Mode = rt.mode
	rt.state.AuthorityID = rt.authorityID
	rt.state.Authorities = rt.authorities.Clone()
	rt.state.InitialView = rt.initialView
	rt.state.HighestVotedView = rt.signer.HighestView()
	rt.state.CommittedHeight = rt.signer.CommittedHeight()
	rt.state.HeadCommitHash = rt.headCommitHashLocked()
	if qc, ok := rt.signer.LockedQC(); ok {
		rt.state.LockedQC = &qc
	} else {
		rt.state.LockedQC = nil
	}
	rt.state.Equivocations = rt.allEquivocationsLocked()
	emitted := make([]string, 0, len(rt.emittedHazards))
	for k := range rt.emittedHazards {
		emitted = append(emitted, k)
	}
	slices.Sort(emitted)
	rt.state.EmittedHazardIDs = emitted
	rt.state.LastWALSeq = rt.walSeq
}

func (rt *bftAuthorityRuntime) headCommitHashLocked() string {
	if len(rt.state.ObservedCommits) == 0 {
		return nex.GenesisEpochPrevCommitHash
	}
	return rt.state.ObservedCommits[len(rt.state.ObservedCommits)-1].CommitHash
}

func (rt *bftAuthorityRuntime) writeSnapshotLocked(now time.Time) error {
	rt.syncSnapshotFieldsLocked()
	if now.IsZero() {
		now = time.Now().UTC()
	}
	rt.state.UpdatedAtUTC = now.UTC().Format(time.RFC3339)
	rt.state.StateDigest = computeSafeNodeStateDigest(rt.state)
	raw, err := json.MarshalIndent(rt.state, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic0600(filepath.Join(rt.stateDir, bftSafeNodeStateFile), append(raw, '\n'))
}

func (rt *bftAuthorityRuntime) recordPreparedVoteLocked(v nex.ConsensusVote) {
	k := fmt.Sprintf("%d:%d", v.View, v.Height)
	if _, exists := rt.preparedSlots[k]; !exists {
		rt.preparedSlots[k] = v.Clone()
		rt.state.PreparedVotes = append(rt.state.PreparedVotes, v.Clone())
	}
}

func (rt *bftAuthorityRuntime) recordCommitVoteLocked(v nex.ConsensusVote) {
	k := fmt.Sprintf("%d:%d", v.View, v.Height)
	if _, exists := rt.commitSlots[k]; !exists {
		rt.commitSlots[k] = v.Clone()
		rt.state.CommitVotes = append(rt.state.CommitVotes, v.Clone())
	}
}

func (rt *bftAuthorityRuntime) recordEquivocationEvidenceLocked(ev nex.EquivocationEvidence) bool {
	if ev.ProofHash == "" {
		return false
	}
	if _, dup := rt.seenEquiv[ev.ProofHash]; dup {
		return false
	}
	rt.seenEquiv[ev.ProofHash] = ev.Clone()
	return true
}

func (rt *bftAuthorityRuntime) allEquivocationsLocked() []nex.EquivocationEvidence {
	seen := make(map[string]bool)
	var out []nex.EquivocationEvidence
	for _, ev := range rt.detector.Evidence() {
		if !seen[ev.ProofHash] {
			seen[ev.ProofHash] = true
			out = append(out, ev.Clone())
		}
	}
	keys := make([]string, 0, len(rt.seenEquiv))
	for k := range rt.seenEquiv {
		if !seen[k] {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	for _, k := range keys {
		out = append(out, rt.seenEquiv[k].Clone())
	}
	return out
}

func (rt *bftAuthorityRuntime) observeProposalDirectLocked(p nex.ConsensusProposal) ([]nex.EquivocationEvidence, error) {
	var found []nex.EquivocationEvidence
	if p.JustifyQC != nil {
		if ev, err := rt.detector.ObserveQC(*p.JustifyQC); err == nil && ev != nil {
			if rt.recordEquivocationEvidenceLocked(*ev) {
				found = append(found, ev.Clone())
			}
		}
	}
	ev, err := rt.detector.ObserveProposal(p)
	if err != nil {
		return found, err
	}
	if ev != nil && rt.recordEquivocationEvidenceLocked(*ev) {
		found = append(found, ev.Clone())
	}
	return found, nil
}

func (rt *bftAuthorityRuntime) observeVoteDirectLocked(v nex.ConsensusVote) ([]nex.EquivocationEvidence, error) {
	ev, err := rt.detector.ObserveVote(v)
	if err != nil {
		return nil, err
	}
	if ev != nil && rt.recordEquivocationEvidenceLocked(*ev) {
		return []nex.EquivocationEvidence{ev.Clone()}, nil
	}
	return nil, nil
}

func (rt *bftAuthorityRuntime) observeQCDirectLocked(qc nex.QuorumCertificate) ([]nex.EquivocationEvidence, error) {
	ev, err := rt.detector.ObserveQC(qc)
	if err != nil {
		return nil, err
	}
	if ev != nil && rt.recordEquivocationEvidenceLocked(*ev) {
		return []nex.EquivocationEvidence{ev.Clone()}, nil
	}
	return nil, nil
}

func (rt *bftAuthorityRuntime) observeCommitDirectLocked(c nex.EpochCommit) ([]nex.EquivocationEvidence, error) {
	var found []nex.EquivocationEvidence
	if ev, err := rt.detector.ObserveQC(c.PrepareQC); err == nil && ev != nil && rt.recordEquivocationEvidenceLocked(*ev) {
		found = append(found, ev.Clone())
	}
	if ev, err := rt.detector.ObserveQC(c.QC()); err == nil && ev != nil && rt.recordEquivocationEvidenceLocked(*ev) {
		found = append(found, ev.Clone())
	}
	for _, prev := range rt.commitsByH[c.Height] {
		if evs, err := nex.DetectConflictingCommits(rt.authorities, prev, c); err == nil {
			for _, ev := range evs {
				if rt.recordEquivocationEvidenceLocked(ev) {
					found = append(found, ev.Clone())
				}
			}
		}
	}
	rt.commitsByH[c.Height] = append(rt.commitsByH[c.Height], c.Clone())
	return found, nil
}

func (e *BFTAuthorityEngine) observeStatusLocked(st *BFTAuthorityStatusResponse, now time.Time) ([]nex.EquivocationEvidence, error) {
	if st == nil {
		return nil, nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	rt := e.rt
	var found []nex.EquivocationEvidence
	if st.PendingProposal != nil {
		evs, _ := rt.observeProposalDirectLocked(*st.PendingProposal)
		found = append(found, evs...)
	}
	if st.LockedQC != nil {
		evs, _ := rt.observeQCDirectLocked(*st.LockedQC)
		found = append(found, evs...)
	}
	if st.PendingPrepareQC != nil {
		evs, _ := rt.observeQCDirectLocked(*st.PendingPrepareQC)
		found = append(found, evs...)
	}
	for _, ev := range st.Equivocations {
		if nex.VerifyEquivocation(rt.authorities, ev) == nil && rt.recordEquivocationEvidenceLocked(ev) {
			found = append(found, ev.Clone())
		}
	}
	for _, ev := range found {
		evCopy := ev.Clone()
		_ = rt.persistRecordLocked(bftWALRecord{Op: "equivocation", Evidence: &evCopy}, now)
	}
	return found, nil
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

func (e *BFTAuthorityEngine) emitNewHazards(ctx context.Context, client SidecarClient, swarmID string, candidates []nex.EquivocationEvidence, mcpCalls *int) (int, error) {
	emitted := 0
	var firstErr error
	for _, ev := range candidates {
		e.mu.Lock()
		already := e.rt != nil && e.rt.emittedHazards[ev.ProofHash]
		clusterID := ""
		if e.rt != nil {
			clusterID = e.rt.clusterID
		}
		e.mu.Unlock()
		if already {
			continue
		}
		args := map[string]any{
			"swarm_id":       swarmID,
			"kind":           "hazard",
			"domain":         "bft-consensus",
			"title":          fmt.Sprintf("BFT Equivocation (%s) by %s at view=%d height=%d", ev.Kind, shortHex(ev.AuthorityID), ev.View, ev.Height),
			"body":           formatEquivocationHazardBody(ev, clusterID),
			"evidence_ref":   ev.ProofHash,
			"notify_channel": "hazards",
		}
		*mcpCalls++
		if _, err := client.CallMCP(ctx, "nex_blackboard_put", args); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		emitted++
		e.mu.Lock()
		if e.rt != nil {
			e.rt.emittedHazards[ev.ProofHash] = true
			evCopy := ev.Clone()
			_ = e.rt.persistRecordLocked(bftWALRecord{Op: "hazard_emitted", Evidence: &evCopy}, e.now())
		}
		e.mu.Unlock()
	}
	return emitted, firstErr
}

func (e *BFTAuthorityEngine) handlePropose(
	ctx context.Context,
	client SidecarClient,
	swarmID string,
	in BFTAuthorityInput,
	status *BFTAuthorityStatusResponse,
	now time.Time,
	hazards []nex.EquivocationEvidence,
) (BFTAuthorityReport, string, []nex.EquivocationEvidence, error) {
	tmpl := in.Proposal
	if tmpl == nil {
		if client == nil || swarmID == "" {
			return e.snapshotReport(swarmID, "error"), "error", hazards, errors.New("proposal template or sidecar client required for propose")
		}
		reqAction := "next"
		e.mu.Lock()
		_, hasLocalLock := e.rt.signer.LockedQC()
		e.mu.Unlock()
		if in.LockedOnly || (hasLocalLock && in.Checkpoint == nil && in.StateRoot == "" && in.PayloadHash == "") {
			reqAction = "next_locked"
		}
		var partialProp *nex.ConsensusProposal
		if reqAction == "next" && (in.StateRoot != "" || in.PayloadHash != "") {
			partialProp = &nex.ConsensusProposal{StateRoot: in.StateRoot, PayloadHash: in.PayloadHash, TimestampUTC: now}
		}
		var propResp BFTAuthorityProposalResponse
		path := "/api/swarms/" + url.PathEscape(swarmID) + "/authority/proposal"
		if err := client.PostJSON(ctx, path, BFTAuthorityProposalRequest{
			Action:     reqAction,
			Proposal:   partialProp,
			Checkpoint: in.Checkpoint,
			View:       in.View,
		}, &propResp); err != nil {
			return e.snapshotReport(swarmID, "proposal_fetch_failed"), "proposal_fetch_failed", hazards, err
		}
		if propResp.Proposal == nil {
			return e.snapshotReport(swarmID, "proposal_fetch_failed"), "proposal_fetch_failed", hazards, errors.New("sidecar returned nil proposal template")
		}
		tmpl = propResp.Proposal
	}

	e.mu.Lock()
	rt := e.rt
	signed, err := rt.signer.SignProposal(*tmpl)
	if err != nil {
		act := classifyRefusalAction(err)
		rep := e.snapshotReportLocked(swarmID, act)
		rep.RefusalReason = err.Error()
		e.mu.Unlock()
		return rep, act, hazards, err
	}
	propCopy := signed.Clone()
	rt.state.SignedProposals = append(rt.state.SignedProposals, signed.Clone())
	evs, _ := rt.observeProposalDirectLocked(signed)
	hazards = append(hazards, evs...)
	if err := rt.persistRecordLocked(bftWALRecord{Op: "sign_proposal", Proposal: &propCopy}, now); err != nil {
		e.mu.Unlock()
		return e.snapshotReport(swarmID, "persist_failed"), "persist_failed", hazards, err
	}
	rep := e.snapshotReportLocked(swarmID, "proposed")
	rep.SignedProposal = &propCopy
	e.mu.Unlock()

	if derefOr(in.SubmitToSidecar, client != nil && swarmID != "") {
		if client == nil || swarmID == "" {
			return rep, "error", hazards, errors.New("sidecar client and swarm_id required to submit proposal")
		}
		var subResp BFTAuthorityProposalResponse
		path := "/api/swarms/" + url.PathEscape(swarmID) + "/authority/proposal"
		if err := client.PostJSON(ctx, path, BFTAuthorityProposalRequest{Action: "submit", Proposal: &propCopy}, &subResp); err != nil {
			return rep, "proposal_submit_failed", hazards, err
		}
		rep.ProposalResp = &subResp
	}
	_ = status
	return rep, "proposed", hazards, nil
}

func (e *BFTAuthorityEngine) handleVotePrepare(
	ctx context.Context,
	client SidecarClient,
	swarmID string,
	in BFTAuthorityInput,
	status *BFTAuthorityStatusResponse,
	now time.Time,
	hazards []nex.EquivocationEvidence,
) (BFTAuthorityReport, string, []nex.EquivocationEvidence, error) {
	prop := in.Proposal
	if prop == nil && status != nil {
		prop = status.PendingProposal
	}
	if prop == nil && client != nil && swarmID != "" {
		if st, err := fetchBFTAuthorityStatus(ctx, client, swarmID); err == nil {
			status = st
			prop = st.PendingProposal
		}
	}
	if prop == nil {
		return e.snapshotReport(swarmID, "no_pending_proposal"), "no_pending_proposal", hazards, errors.New("no proposal provided or pending on authority status")
	}

	e.mu.Lock()
	rt := e.rt
	evs, obsErr := rt.observeProposalDirectLocked(*prop)
	hazards = append(hazards, evs...)
	for _, ev := range evs {
		evCopy := ev.Clone()
		_ = rt.persistRecordLocked(bftWALRecord{Op: "equivocation", Evidence: &evCopy}, now)
	}
	if len(evs) > 0 {
		rep := e.snapshotReportLocked(swarmID, "refused_equivocation")
		rep.RefusalReason = fmt.Sprintf("proposal equivocation detected by %s", evs[0].AuthorityID)
		e.mu.Unlock()
		return rep, "refused_equivocation", hazards, &nex.EquivocationError{Evidence: evs[0]}
	}
	if obsErr != nil {
		rep := e.snapshotReportLocked(swarmID, "refused")
		rep.RefusalReason = obsErr.Error()
		e.mu.Unlock()
		return rep, "refused", hazards, obsErr
	}

	slotKey := fmt.Sprintf("%d:%d", prop.View, prop.Height)
	_, alreadyPrepared := rt.preparedSlots[slotKey]
	vote, err := rt.signer.VotePrepare(*prop)
	if err != nil {
		act := classifyRefusalAction(err)
		rep := e.snapshotReportLocked(swarmID, act)
		rep.RefusalReason = err.Error()
		e.mu.Unlock()
		return rep, act, hazards, err
	}
	propCopy := prop.Clone()
	voteCopy := vote.Clone()
	if !alreadyPrepared {
		rt.recordPreparedVoteLocked(vote)
		if vevs, _ := rt.observeVoteDirectLocked(vote); len(vevs) > 0 {
			hazards = append(hazards, vevs...)
		}
		if err := rt.persistRecordLocked(bftWALRecord{Op: "vote_prepare", Proposal: &propCopy}, now); err != nil {
			e.mu.Unlock()
			return e.snapshotReport(swarmID, "persist_failed"), "persist_failed", hazards, err
		}
	}
	rep := e.snapshotReportLocked(swarmID, "voted_prepare")
	rep.SignedVote = &voteCopy
	e.mu.Unlock()

	if derefOr(in.SubmitToSidecar, client != nil && swarmID != "") {
		if client == nil || swarmID == "" {
			return rep, "error", hazards, errors.New("sidecar client and swarm_id required to submit vote")
		}
		var voteResp BFTAuthorityVoteResponse
		path := "/api/swarms/" + url.PathEscape(swarmID) + "/authority/vote"
		if err := client.PostJSON(ctx, path, BFTAuthorityVoteRequest{Action: "vote", Vote: &voteCopy}, &voteResp); err != nil {
			return rep, "vote_submit_failed", hazards, err
		}
		rep.VoteResp = &voteResp
		hazards = e.ingestVoteResponseLocked(&rep, &voteResp, now, hazards)
	}
	return rep, "voted_prepare", hazards, nil
}

func (e *BFTAuthorityEngine) handleVoteCommit(
	ctx context.Context,
	client SidecarClient,
	swarmID string,
	in BFTAuthorityInput,
	status *BFTAuthorityStatusResponse,
	now time.Time,
	hazards []nex.EquivocationEvidence,
) (BFTAuthorityReport, string, []nex.EquivocationEvidence, error) {
	prepQC := in.PrepareQC
	if prepQC == nil && status != nil {
		prepQC = status.PendingPrepareQC
	}
	if prepQC == nil && client != nil && swarmID != "" {
		if st, err := fetchBFTAuthorityStatus(ctx, client, swarmID); err == nil {
			status = st
			prepQC = st.PendingPrepareQC
		}
	}
	if prepQC == nil {
		return e.snapshotReport(swarmID, "no_prepare_qc"), "no_prepare_qc", hazards, errors.New("no prepare_qc provided or pending on authority status")
	}

	e.mu.Lock()
	rt := e.rt
	evs, obsErr := rt.observeQCDirectLocked(*prepQC)
	hazards = append(hazards, evs...)
	for _, ev := range evs {
		evCopy := ev.Clone()
		_ = rt.persistRecordLocked(bftWALRecord{Op: "equivocation", Evidence: &evCopy}, now)
	}
	if len(evs) > 0 {
		rep := e.snapshotReportLocked(swarmID, "refused_equivocation")
		rep.RefusalReason = fmt.Sprintf("prepare_qc equivocation detected by %s", evs[0].AuthorityID)
		e.mu.Unlock()
		return rep, "refused_equivocation", hazards, &nex.EquivocationError{Evidence: evs[0]}
	}
	if obsErr != nil {
		rep := e.snapshotReportLocked(swarmID, "refused")
		rep.RefusalReason = obsErr.Error()
		e.mu.Unlock()
		return rep, "refused", hazards, obsErr
	}

	slotKey := fmt.Sprintf("%d:%d", prepQC.View, prepQC.Height)
	_, alreadyCommitted := rt.commitSlots[slotKey]
	vote, err := rt.signer.VoteCommit(*prepQC)
	if err != nil {
		act := classifyRefusalAction(err)
		rep := e.snapshotReportLocked(swarmID, act)
		rep.RefusalReason = err.Error()
		e.mu.Unlock()
		return rep, act, hazards, err
	}
	qcCopy := prepQC.Clone()
	voteCopy := vote.Clone()
	if !alreadyCommitted {
		rt.recordCommitVoteLocked(vote)
		if vevs, _ := rt.observeVoteDirectLocked(vote); len(vevs) > 0 {
			hazards = append(hazards, vevs...)
		}
		if err := rt.persistRecordLocked(bftWALRecord{Op: "vote_commit", PrepareQC: &qcCopy}, now); err != nil {
			e.mu.Unlock()
			return e.snapshotReport(swarmID, "persist_failed"), "persist_failed", hazards, err
		}
	}
	rep := e.snapshotReportLocked(swarmID, "voted_commit")
	rep.SignedVote = &voteCopy
	e.mu.Unlock()

	if derefOr(in.SubmitToSidecar, client != nil && swarmID != "") {
		if client == nil || swarmID == "" {
			return rep, "error", hazards, errors.New("sidecar client and swarm_id required to submit commit vote")
		}
		var voteResp BFTAuthorityVoteResponse
		path := "/api/swarms/" + url.PathEscape(swarmID) + "/authority/vote"
		if err := client.PostJSON(ctx, path, BFTAuthorityVoteRequest{Action: "vote", Vote: &voteCopy}, &voteResp); err != nil {
			return rep, "vote_submit_failed", hazards, err
		}
		rep.VoteResp = &voteResp
		hazards = e.ingestVoteResponseLocked(&rep, &voteResp, now, hazards)
		if voteResp.Committed && voteResp.EpochCommit != nil {
			return rep, "committed", hazards, nil
		}
	}
	return rep, "voted_commit", hazards, nil
}

func (e *BFTAuthorityEngine) handleSubmitPrepareQC(
	ctx context.Context,
	client SidecarClient,
	swarmID string,
	in BFTAuthorityInput,
	now time.Time,
	hazards []nex.EquivocationEvidence,
) (BFTAuthorityReport, string, []nex.EquivocationEvidence, error) {
	if in.PrepareQC == nil {
		return e.snapshotReport(swarmID, "error"), "error", hazards, errors.New("prepare_qc is required for submit_prepare_qc")
	}
	e.mu.Lock()
	evs, obsErr := e.rt.observeQCDirectLocked(*in.PrepareQC)
	hazards = append(hazards, evs...)
	qcCopy := in.PrepareQC.Clone()
	if obsErr == nil {
		_ = e.rt.persistRecordLocked(bftWALRecord{Op: "observe_qc", QC: &qcCopy}, now)
	}
	rep := e.snapshotReportLocked(swarmID, "submitted_prepare_qc")
	e.mu.Unlock()
	if obsErr != nil {
		return rep, "refused", hazards, obsErr
	}
	if client == nil || swarmID == "" {
		return rep, "error", hazards, errors.New("sidecar client and swarm_id required for submit_prepare_qc")
	}
	var voteResp BFTAuthorityVoteResponse
	path := "/api/swarms/" + url.PathEscape(swarmID) + "/authority/vote"
	if err := client.PostJSON(ctx, path, BFTAuthorityVoteRequest{Action: "prepare_qc", PrepareQC: &qcCopy}, &voteResp); err != nil {
		return rep, "prepare_qc_submit_failed", hazards, err
	}
	rep.VoteResp = &voteResp
	hazards = e.ingestVoteResponseLocked(&rep, &voteResp, now, hazards)
	return rep, "submitted_prepare_qc", hazards, nil
}

func (e *BFTAuthorityEngine) ingestVoteResponseLocked(rep *BFTAuthorityReport, resp *BFTAuthorityVoteResponse, now time.Time, hazards []nex.EquivocationEvidence) []nex.EquivocationEvidence {
	e.mu.Lock()
	defer e.mu.Unlock()
	rt := e.rt
	if resp.QC != nil {
		qc := resp.QC.Clone()
		rep.FormedQC = &qc
		if evs, err := rt.observeQCDirectLocked(qc); err == nil {
			hazards = append(hazards, evs...)
		}
		_ = rt.persistRecordLocked(bftWALRecord{Op: "observe_qc", QC: &qc}, now)
	}
	if resp.Committed && resp.EpochCommit != nil {
		cm := resp.EpochCommit.Clone()
		rep.EpochCommit = &cm
		if evs, err := rt.observeCommitDirectLocked(cm); err == nil {
			hazards = append(hazards, evs...)
		}
		if rt.signer.ObserveCommit(cm) == nil {
			rt.state.ObservedCommits = append(rt.state.ObservedCommits, cm.Clone())
			_ = rt.persistRecordLocked(bftWALRecord{Op: "observe_commit", Commit: &cm}, now)
		}
	}
	for _, ev := range resp.Equivocations {
		if nex.VerifyEquivocation(rt.authorities, ev) == nil && rt.recordEquivocationEvidenceLocked(ev) {
			evCopy := ev.Clone()
			hazards = append(hazards, evCopy)
			_ = rt.persistRecordLocked(bftWALRecord{Op: "equivocation", Evidence: &evCopy}, now)
		}
	}
	updated := e.snapshotReportLocked(rep.SwarmID, rep.Action)
	updated.SignedProposal, updated.SignedVote, updated.SignedViewChange = rep.SignedProposal, rep.SignedVote, rep.SignedViewChange
	updated.FormedQC, updated.EpochCommit, updated.VoteResp = rep.FormedQC, rep.EpochCommit, rep.VoteResp
	*rep = updated
	return hazards
}

func (e *BFTAuthorityEngine) handleViewChange(
	ctx context.Context,
	client SidecarClient,
	swarmID string,
	in BFTAuthorityInput,
	now time.Time,
	hazards []nex.EquivocationEvidence,
) (BFTAuthorityReport, string, []nex.EquivocationEvidence, error) {
	e.mu.Lock()
	rt := e.rt
	newView := in.NewView
	if newView == 0 {
		newView = rt.signer.HighestView() + 1
	}
	vc, err := rt.signer.SignViewChange(newView)
	if err != nil {
		act := classifyRefusalAction(err)
		rep := e.snapshotReportLocked(swarmID, act)
		rep.RefusalReason = err.Error()
		e.mu.Unlock()
		return rep, act, hazards, err
	}
	vcCopy := vc.Clone()
	rt.state.ViewChangeVotes = append(rt.state.ViewChangeVotes, vcCopy.Clone())
	if err := rt.persistRecordLocked(bftWALRecord{Op: "view_change", NewView: newView, ViewChange: &vcCopy}, now); err != nil {
		e.mu.Unlock()
		return e.snapshotReport(swarmID, "persist_failed"), "persist_failed", hazards, err
	}
	rep := e.snapshotReportLocked(swarmID, "view_change_signed")
	rep.SignedViewChange = &vcCopy
	e.mu.Unlock()

	if derefOr(in.SubmitToSidecar, client != nil && swarmID != "") {
		if client == nil || swarmID == "" {
			return rep, "error", hazards, errors.New("sidecar client and swarm_id required for view-change")
		}
		var vcResp BFTAuthorityViewChangeResponse
		path := "/api/swarms/" + url.PathEscape(swarmID) + "/authority/view-change"
		if err := client.PostJSON(ctx, path, BFTAuthorityViewChangeRequest{Vote: &vcCopy, Advance: in.AdvanceView}, &vcResp); err != nil {
			return rep, "view_change_submit_failed", hazards, err
		}
		rep.ViewChangeResp = &vcResp
		if vcResp.LockedQC != nil {
			e.mu.Lock()
			if evs, obsErr := e.rt.observeQCDirectLocked(*vcResp.LockedQC); obsErr == nil && len(evs) > 0 {
				hazards = append(hazards, evs...)
				for _, ev := range evs {
					evCopy := ev.Clone()
					_ = e.rt.persistRecordLocked(bftWALRecord{Op: "equivocation", Evidence: &evCopy}, now)
				}
			}
			e.mu.Unlock()
		}
		if vcResp.Advanced {
			rep.Action = "view_advanced"
			return rep, "view_advanced", hazards, nil
		}
	}
	return rep, "view_change_signed", hazards, nil
}

func (e *BFTAuthorityEngine) handleObserveCommit(in BFTAuthorityInput, now time.Time, hazards []nex.EquivocationEvidence) (BFTAuthorityReport, string, []nex.EquivocationEvidence, error) {
	commit := in.EpochCommit
	if commit == nil && in.CertifiedCheckpoint != nil {
		c := in.CertifiedCheckpoint.Commit
		commit = &c
	}
	if commit == nil {
		return e.snapshotReport(in.SwarmID, "error"), "error", hazards, errors.New("epoch_commit is required for observe_commit")
	}

	e.mu.Lock()
	rt := e.rt
	evs, _ := rt.observeCommitDirectLocked(*commit)
	hazards = append(hazards, evs...)
	for _, ev := range evs {
		evCopy := ev.Clone()
		_ = rt.persistRecordLocked(bftWALRecord{Op: "equivocation", Evidence: &evCopy}, now)
	}
	if err := rt.signer.ObserveCommit(*commit); err != nil {
		act := classifyRefusalAction(err)
		rep := e.snapshotReportLocked(in.SwarmID, act)
		rep.RefusalReason = err.Error()
		e.mu.Unlock()
		return rep, act, hazards, err
	}
	cmCopy := commit.Clone()
	rt.state.ObservedCommits = append(rt.state.ObservedCommits, cmCopy.Clone())
	if err := rt.persistRecordLocked(bftWALRecord{Op: "observe_commit", Commit: &cmCopy}, now); err != nil {
		e.mu.Unlock()
		return e.snapshotReport(in.SwarmID, "persist_failed"), "persist_failed", hazards, err
	}
	rep := e.snapshotReportLocked(in.SwarmID, "commit_observed")
	rep.EpochCommit = &cmCopy
	e.mu.Unlock()
	return rep, "commit_observed", hazards, nil
}

func (e *BFTAuthorityEngine) handleObserveBatch(swarmID string, in BFTAuthorityInput, now time.Time, hazards []nex.EquivocationEvidence) (BFTAuthorityReport, string, []nex.EquivocationEvidence, error) {
	e.mu.Lock()
	rt := e.rt
	var firstObsErr error
	for i := range in.ObserveProposals {
		p := in.ObserveProposals[i].Clone()
		evs, err := rt.observeProposalDirectLocked(p)
		hazards = append(hazards, evs...)
		if err != nil {
			if firstObsErr == nil {
				firstObsErr = err
			}
			continue
		}
		_ = rt.persistRecordLocked(bftWALRecord{Op: "observe_proposal", Proposal: &p}, now)
	}
	for i := range in.ObserveVotes {
		v := in.ObserveVotes[i].Clone()
		evs, err := rt.observeVoteDirectLocked(v)
		hazards = append(hazards, evs...)
		if err != nil {
			if firstObsErr == nil {
				firstObsErr = err
			}
			continue
		}
		_ = rt.persistRecordLocked(bftWALRecord{Op: "observe_vote", Vote: &v}, now)
	}
	for i := range in.ObserveQCs {
		qc := in.ObserveQCs[i].Clone()
		evs, err := rt.observeQCDirectLocked(qc)
		hazards = append(hazards, evs...)
		if err != nil {
			if firstObsErr == nil {
				firstObsErr = err
			}
			continue
		}
		_ = rt.persistRecordLocked(bftWALRecord{Op: "observe_qc", QC: &qc}, now)
	}
	for i := range in.ObserveCommits {
		cm := in.ObserveCommits[i].Clone()
		if err := nex.VerifyEpochCommit(rt.authorities, cm); err != nil {
			if firstObsErr == nil {
				firstObsErr = err
			}
			continue
		}
		evs, _ := rt.observeCommitDirectLocked(cm)
		hazards = append(hazards, evs...)
		if cm.Height == rt.signer.CommittedHeight()+1 {
			if rt.signer.ObserveCommit(cm) == nil {
				rt.state.ObservedCommits = append(rt.state.ObservedCommits, cm.Clone())
				_ = rt.persistRecordLocked(bftWALRecord{Op: "observe_commit", Commit: &cm}, now)
			}
		}
	}
	for _, ev := range hazards {
		evCopy := ev.Clone()
		_ = rt.persistRecordLocked(bftWALRecord{Op: "equivocation", Evidence: &evCopy}, now)
	}
	act := "observed"
	if len(hazards) > 0 {
		act = "equivocation_detected"
	} else if firstObsErr != nil {
		act = "refused"
	}
	rep := e.snapshotReportLocked(swarmID, act)
	e.mu.Unlock()
	if len(hazards) == 0 && firstObsErr != nil {
		return rep, act, hazards, firstObsErr
	}
	return rep, act, hazards, nil
}

func (e *BFTAuthorityEngine) handleCheckpoint(
	ctx context.Context,
	client SidecarClient,
	swarmID string,
	in BFTAuthorityInput,
	now time.Time,
	hazards []nex.EquivocationEvidence,
) (BFTAuthorityReport, string, []nex.EquivocationEvidence, error) {
	if client == nil || swarmID == "" {
		return e.snapshotReport(swarmID, "error"), "error", hazards, errors.New("sidecar client and swarm_id required for checkpoint")
	}
	kind := firstNonEmpty(strings.ToLower(strings.TrimSpace(in.CheckpointKind)), defaultBFTCheckpointKd)
	if in.CertifiedCheckpoint != nil {
		e.mu.Lock()
		evs, _ := e.rt.observeCommitDirectLocked(in.CertifiedCheckpoint.Commit)
		hazards = append(hazards, evs...)
		err := nex.VerifyEpochCommit(e.rt.authorities, in.CertifiedCheckpoint.Commit)
		e.mu.Unlock()
		if err != nil {
			return e.snapshotReport(swarmID, "refused"), "refused", hazards, fmt.Errorf("invalid certified checkpoint commit: %w", err)
		}
		if _, _, err := nex.ComputeCheckpointPayloadHash(in.CertifiedCheckpoint.Payload); err != nil {
			return e.snapshotReport(swarmID, "refused"), "refused", hazards, fmt.Errorf("invalid checkpoint payload: %w", err)
		}
	}
	reqBody := BFTAuthorityCheckpointRequest{
		Kind:        kind,
		TaskName:    strings.TrimSpace(in.TaskName),
		GateID:      strings.TrimSpace(in.GateID),
		Checkpoint:  in.CertifiedCheckpoint,
		EpochCommit: in.EpochCommit,
	}
	var cpResp BFTAuthorityCheckpointResponse
	path := "/api/swarms/" + url.PathEscape(swarmID) + "/authority/checkpoint"
	if err := client.PostJSON(ctx, path, reqBody, &cpResp); err != nil {
		return e.snapshotReport(swarmID, "checkpoint_failed"), "checkpoint_failed", hazards, err
	}
	if in.CertifiedCheckpoint != nil {
		e.mu.Lock()
		if in.CertifiedCheckpoint.Commit.Height == e.rt.signer.CommittedHeight()+1 {
			if e.rt.signer.ObserveCommit(in.CertifiedCheckpoint.Commit) == nil {
				cmCopy := in.CertifiedCheckpoint.Commit.Clone()
				e.rt.state.ObservedCommits = append(e.rt.state.ObservedCommits, cmCopy.Clone())
				_ = e.rt.persistRecordLocked(bftWALRecord{Op: "observe_commit", Commit: &cmCopy}, now)
			}
		}
		e.mu.Unlock()
	}
	rep := e.snapshotReport(swarmID, "checkpoint_anchored")
	rep.CheckpointResp = &cpResp
	return rep, "checkpoint_anchored", hazards, nil
}

func (e *BFTAuthorityEngine) handleStep(
	ctx context.Context,
	client SidecarClient,
	swarmID string,
	in BFTAuthorityInput,
	status *BFTAuthorityStatusResponse,
	now time.Time,
	hazards []nex.EquivocationEvidence,
) (BFTAuthorityReport, string, []nex.EquivocationEvidence, error) {
	if status == nil {
		return e.snapshotReport(swarmID, "error"), "error", hazards, errors.New("status required for step")
	}
	if in.EpochCommit != nil {
		rep, act, hz, err := e.handleObserveCommit(in, now, hazards)
		hazards = hz
		if err != nil {
			return rep, act, hazards, err
		}
	}
	if status.PendingPrepareQC != nil {
		slotKey := fmt.Sprintf("%d:%d", status.PendingPrepareQC.View, status.PendingPrepareQC.Height)
		e.mu.Lock()
		_, alreadyCommitted := e.rt.commitSlots[slotKey]
		e.mu.Unlock()
		if !alreadyCommitted {
			rep, act, hz, err := e.handleVoteCommit(ctx, client, swarmID, in, status, now, hazards)
			rep.Status = status
			return rep, act, hz, err
		}
		rep := e.snapshotReport(swarmID, "idle")
		rep.Status = status
		return rep, "idle", hazards, nil
	}
	if status.PendingProposal != nil {
		slotKey := fmt.Sprintf("%d:%d", status.PendingProposal.View, status.PendingProposal.Height)
		e.mu.Lock()
		_, alreadyPrepared := e.rt.preparedSlots[slotKey]
		e.mu.Unlock()
		if !alreadyPrepared {
			rep, act, hz, err := e.handleVotePrepare(ctx, client, swarmID, in, status, now, hazards)
			if err == nil && rep.FormedQC != nil {
				in2 := in
				in2.PrepareQC = rep.FormedQC
				return e.handleVoteCommit(ctx, client, swarmID, in2, status, now, hz)
			}
			rep.Status = status
			return rep, act, hz, err
		}
		rep := e.snapshotReport(swarmID, "idle")
		rep.Status = status
		return rep, "idle", hazards, nil
	}
	e.mu.Lock()
	leader, lErr := e.rt.authorities.LeaderForView(status.CurrentView)
	isLeader := lErr == nil && leader.ID == e.rt.authorityID
	_, hasLock := e.rt.signer.LockedQC()
	e.mu.Unlock()

	if isLeader && (hasLock || in.Checkpoint != nil || (in.StateRoot != "" && in.PayloadHash != "")) {
		rep, act, hz, err := e.handlePropose(ctx, client, swarmID, in, status, now, hazards)
		if err != nil || rep.SignedProposal == nil {
			rep.Status = status
			return rep, act, hz, err
		}
		inPrep := in
		inPrep.Proposal = rep.SignedProposal
		vRep, vAct, hz2, vErr := e.handleVotePrepare(ctx, client, swarmID, inPrep, status, now, hz)
		if vErr == nil && vRep.FormedQC != nil {
			inCommit := in
			inCommit.PrepareQC = vRep.FormedQC
			cRep, cAct, hz3, cErr := e.handleVoteCommit(ctx, client, swarmID, inCommit, status, now, hz2)
			cRep.SignedProposal = rep.SignedProposal
			cRep.ProposalResp = rep.ProposalResp
			cRep.Status = status
			return cRep, cAct, hz3, cErr
		}
		vRep.SignedProposal = rep.SignedProposal
		vRep.ProposalResp = rep.ProposalResp
		vRep.Status = status
		return vRep, vAct, hz2, vErr
	}

	rep := e.snapshotReport(swarmID, "idle")
	rep.Status = status
	if len(hazards) > 0 {
		return rep, "equivocation_detected", hazards, nil
	}
	return rep, "idle", hazards, nil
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

func normalizeProposalUTC(p *nex.ConsensusProposal) {
	if p != nil {
		p.TimestampUTC = p.TimestampUTC.UTC()
		normalizeQCUTC(p.JustifyQC)
	}
}

func normalizeVoteUTC(v *nex.ConsensusVote) {
	if v != nil {
		v.TimestampUTC = v.TimestampUTC.UTC()
		normalizeQCUTC(v.JustifyQC)
	}
}

func normalizeQCUTC(qc *nex.QuorumCertificate) {
	for cur, depth := qc, 0; cur != nil && depth <= 66; cur, depth = cur.JustifyQC, depth+1 {
		cur.TimestampUTC = cur.TimestampUTC.UTC()
	}
}

func normalizeCommitUTC(c *nex.EpochCommit) {
	if c != nil {
		c.TimestampUTC = c.TimestampUTC.UTC()
		normalizeQCUTC(&c.PrepareQC)
	}
}

func normalizeWALRecordUTC(rec *bftWALRecord) {
	normalizeProposalUTC(rec.Proposal)
	normalizeQCUTC(rec.PrepareQC)
	normalizeVoteUTC(rec.Vote)
	normalizeQCUTC(rec.QC)
	normalizeCommitUTC(rec.Commit)
	if rec.ViewChange != nil {
		normalizeQCUTC(rec.ViewChange.LockedQC)
	}
	if rec.Evidence != nil {
		normalizeVoteUTC(rec.Evidence.VoteA)
		normalizeVoteUTC(rec.Evidence.VoteB)
		normalizeProposalUTC(rec.Evidence.ProposalA)
		normalizeProposalUTC(rec.Evidence.ProposalB)
	}
}

func normalizeStateUTC(st *BFTPersistentSafeNodeState) {
	normalizeQCUTC(st.LockedQC)
	for i := range st.PreparedVotes {
		normalizeVoteUTC(&st.PreparedVotes[i])
	}
	for i := range st.CommitVotes {
		normalizeVoteUTC(&st.CommitVotes[i])
	}
	for i := range st.ViewChangeVotes {
		normalizeQCUTC(st.ViewChangeVotes[i].LockedQC)
	}
	for i := range st.SignedProposals {
		normalizeProposalUTC(&st.SignedProposals[i])
	}
	for i := range st.ObservedCommits {
		normalizeCommitUTC(&st.ObservedCommits[i])
	}
	for i := range st.Equivocations {
		normalizeVoteUTC(st.Equivocations[i].VoteA)
		normalizeVoteUTC(st.Equivocations[i].VoteB)
		normalizeProposalUTC(st.Equivocations[i].ProposalA)
		normalizeProposalUTC(st.Equivocations[i].ProposalB)
	}
}

func domainDigestHex(domain string, v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	h := sha256.New()
	h.Write([]byte(domain))
	h.Write(raw)
	return hex.EncodeToString(h.Sum(nil))
}

func computeSafeNodeStateDigest(st BFTPersistentSafeNodeState) string {
	cp := st
	cp.StateDigest = ""
	cp.LockedQC = cloneQCPtr(st.LockedQC)
	cp.PreparedVotes = slices.Clone(st.PreparedVotes)
	cp.CommitVotes = slices.Clone(st.CommitVotes)
	cp.ViewChangeVotes = slices.Clone(st.ViewChangeVotes)
	cp.SignedProposals = slices.Clone(st.SignedProposals)
	cp.ObservedCommits = slices.Clone(st.ObservedCommits)
	cp.Equivocations = slices.Clone(st.Equivocations)
	normalizeStateUTC(&cp)
	return domainDigestHex(bftStateDomain, cp)
}

func computeWALRecordDigest(rec bftWALRecord) string {
	cp := rec
	cp.Digest = ""
	normalizeWALRecordUTC(&cp)
	return domainDigestHex(bftWALDomain, cp)
}

func computeIdentityDigest(rec persistedAuthorityIdentity) string {
	cp := rec
	cp.Digest = ""
	return domainDigestHex(bftIdentityDomain, cp)
}

func cloneQCPtr(qc *nex.QuorumCertificate) *nex.QuorumCertificate {
	if qc == nil {
		return nil
	}
	c := qc.Clone()
	return &c
}
