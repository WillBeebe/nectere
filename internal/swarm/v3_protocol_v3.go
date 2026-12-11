package swarm

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"

	"github.com/WillBeebe/nexum/v3/nex"
)

// V3GradedReviewInput captures the inputs for signing a ProtocolSpecV3 GradedReview.
type V3GradedReviewInput struct {
	StageID         string             `json:"stage_id"`
	TargetDigest    string             `json:"target_digest"`
	ModelFamily     string             `json:"model_family"`
	Severity        nex.ReviewSeverity `json:"severity"`
	Approve         bool               `json:"approve"`
	Score           float64            `json:"score"`
	Assessment      string             `json:"assessment"`
	ChallengeDigest string             `json:"challenge_digest,omitempty"`
}

// NormalizeV3ReviewSeverity canonicalizes a graded review severity string and fails closed on unknowns.
func NormalizeV3ReviewSeverity(raw string) (nex.ReviewSeverity, error) {
	sev := nex.ReviewSeverity(strings.ToLower(strings.TrimSpace(raw)))
	if !sev.Valid() {
		return "", fmt.Errorf("%w: unsupported severity %q (want advisory, minor, major, critical, or blocking)", nex.ErrProtocolV3Review, raw)
	}
	return sev, nil
}

// ComputeV3ChallengeDigest derives the canonical SHA-256 ChallengeDigest pinning spec.Digest().
func ComputeV3ChallengeDigest(spec nex.ProtocolSpecV3, stageID, targetDigest string) (string, error) {
	return nex.ComputeReviewChallengeDigest(spec, stageID, targetDigest)
}

// SignV3GradedReview validates input severity/score invariants, derives/checks ChallengeDigest,
// and returns an Ed25519-signed GradedReview.
func SignV3GradedReview(spec nex.ProtocolSpecV3, reviewer nex.Identity, in V3GradedReviewInput) (nex.GradedReview, error) {
	pub, err := reviewer.Public()
	if err != nil {
		return nex.GradedReview{}, fmt.Errorf("%w: %v", nex.ErrProtocolV3Signature, err)
	}
	if !in.Severity.Valid() {
		return nex.GradedReview{}, fmt.Errorf("%w: invalid review severity %q", nex.ErrProtocolV3Review, in.Severity)
	}
	if in.Severity == nex.SeverityBlocking && in.Approve {
		return nex.GradedReview{}, fmt.Errorf("%w: blocking severity cannot approve", nex.ErrProtocolV3Review)
	}
	if math.IsNaN(in.Score) || math.IsInf(in.Score, 0) || in.Score < 0.0 || in.Score > 1.0 {
		return nex.GradedReview{}, fmt.Errorf("%w: score %v out of [0,1]", nex.ErrProtocolV3Review, in.Score)
	}
	expectedChallenge, err := nex.ComputeReviewChallengeDigest(spec, in.StageID, in.TargetDigest)
	if err != nil {
		return nex.GradedReview{}, err
	}
	challenge := strings.TrimSpace(in.ChallengeDigest)
	if challenge == "" {
		challenge = expectedChallenge
	} else if challenge != expectedChallenge {
		return nex.GradedReview{}, fmt.Errorf("%w: challenge_digest mismatch", nex.ErrProtocolV3Review)
	}
	return nex.SignGradedReview(reviewer, nex.GradedReview{
		ProtocolID:      spec.ProtocolID,
		StageID:         in.StageID,
		TargetDigest:    in.TargetDigest,
		ReviewerID:      pub.ID(),
		ModelFamily:     strings.ToLower(strings.TrimSpace(in.ModelFamily)),
		Severity:        in.Severity,
		Approve:         in.Approve,
		Score:           in.Score,
		Assessment:      in.Assessment,
		ChallengeDigest: challenge,
	})
}

// SignV3GradedReviewFromVault signs a GradedReview using a member's vaulted Ed25519 identity.
func SignV3GradedReviewFromVault(spec nex.ProtocolSpecV3, vault *KeyVault, memberName string, in V3GradedReviewInput) (nex.GradedReview, error) {
	if vault == nil {
		return nex.GradedReview{}, fmt.Errorf("%w: nil keyvault", nex.ErrProtocolV3Signature)
	}
	id, _, ok, err := vault.Identity(memberName)
	if err != nil || !ok {
		return nex.GradedReview{}, fmt.Errorf("%w: member @%s identity unavailable: %v", nex.ErrProtocolV3Signature, memberName, err)
	}
	return SignV3GradedReview(spec, id, in)
}

// V3StageReviewIsBlocking reports whether rev is a blocking dissent under stageID's policy.
func V3StageReviewIsBlocking(spec nex.ProtocolSpecV3, stageID string, rev nex.GradedReview) (bool, error) {
	stSpec, ok := findProtocolV3Stage(spec, stageID)
	if !ok {
		return false, nex.ErrProtocolV3Stage
	}
	policy := effectiveV3ReviewPolicy(spec, stSpec)
	if err := policy.Validate(); err != nil {
		return false, err
	}
	if !rev.Severity.Valid() {
		return false, nex.ErrProtocolV3Review
	}
	return !rev.Approve || rev.Severity.IsBlocking(policy), nil
}

// EvaluateWitnessQuorum evaluates reviews against quorum, policy, and optional workerModelFamily.
func EvaluateWitnessQuorum(quorum nex.WitnessQuorum, policy nex.GradedReviewPolicy, reviews []nex.GradedReview, workerModelFamily string) (nex.QuorumEvaluation, error) {
	return quorum.EvaluateQuorumWithContext(reviews, policy, strings.ToLower(strings.TrimSpace(workerModelFamily)))
}

func participantMap(participants []nex.Public) map[string]nex.Public {
	pubByID := make(map[string]nex.Public, len(participants))
	for _, p := range participants {
		pubByID[p.ID()] = p
	}
	return pubByID
}

func verifyV3GradedReview(spec nex.ProtocolSpecV3, stSpec nex.StageSpec, pubByID map[string]nex.Public, requireParticipant bool, expectedTarget string, rev nex.GradedReview) error {
	if !isHex64(rev.TargetDigest) {
		return nex.ErrProtocolV3Review
	}
	if expectedTarget != "" && rev.TargetDigest != expectedTarget {
		return nex.ErrProtocolV3Review
	}
	expectedChallenge, err := nex.ComputeReviewChallengeDigest(spec, stSpec.ID, rev.TargetDigest)
	if err != nil || rev.ChallengeDigest != expectedChallenge {
		return nex.ErrProtocolV3Review
	}
	if len(stSpec.AllowedWitnesses) > 0 && !slices.Contains(stSpec.AllowedWitnesses, rev.ReviewerID) {
		return nex.ErrProtocolV3Review
	}
	if requireParticipant {
		rPub, found := pubByID[rev.ReviewerID]
		if !found {
			return nex.ErrProtocolV3Signature
		}
		if err := nex.VerifyGradedReview(rPub, rev); err != nil {
			return err
		}
	}
	return nil
}

func evalV3StageQuorum(quorum *nex.WitnessQuorum, policy nex.GradedReviewPolicy, reviews []nex.GradedReview, workerModelFamily string) (nex.QuorumEvaluation, error) {
	if quorum == nil {
		if len(reviews) == 0 {
			return nex.QuorumEvaluation{Status: nex.QuorumPending, Reason: "awaiting_reviews"}, nil
		}
		q := nex.WitnessQuorum{RequiredM: len(reviews), TotalN: len(reviews)}
		quorum = &q
	}
	return quorum.EvaluateQuorumWithContext(reviews, policy, strings.ToLower(strings.TrimSpace(workerModelFamily)))
}

// EvaluateV3StageQuorum verifies all reviews' TargetDigest, ChallengeDigest, signatures,
// AllowedWitnesses, and SoDValidator, then evaluates WitnessQuorum and GradedReviewPolicy.
func EvaluateV3StageQuorum(spec nex.ProtocolSpecV3, stageID string, reviews []nex.GradedReview, workerModelFamily string) (nex.QuorumEvaluation, error) {
	stSpec, ok := findProtocolV3Stage(spec, stageID)
	if !ok {
		return nex.QuorumEvaluation{}, nex.ErrProtocolV3Stage
	}
	pubByID := participantMap(spec.Participants)
	var targetDigest string
	seenReviewers := make(map[string]bool, len(reviews))
	for _, rev := range reviews {
		if rev.ProtocolID != spec.ProtocolID || rev.StageID != stageID || seenReviewers[rev.ReviewerID] {
			return nex.QuorumEvaluation{}, nex.ErrProtocolV3Review
		}
		seenReviewers[rev.ReviewerID] = true
		if err := verifyV3GradedReview(spec, stSpec, pubByID, len(pubByID) > 0, targetDigest, rev); err != nil {
			return nex.QuorumEvaluation{}, err
		}
		if targetDigest == "" {
			targetDigest = rev.TargetDigest
		}
		if spec.SoDValidator != nil {
			if err := spec.SoDValidator.ValidateSoD(spec, nex.SoDAction{
				ProtocolID:  spec.ProtocolID,
				StageID:     stageID,
				ActorID:     rev.ReviewerID,
				Role:        "witness",
				ModelFamily: rev.ModelFamily,
			}); err != nil {
				return nex.QuorumEvaluation{}, fmt.Errorf("%w: %w", nex.ErrProtocolV3SoD, err)
			}
		}
	}
	return evalV3StageQuorum(stSpec.Quorum, effectiveV3ReviewPolicy(spec, stSpec), reviews, workerModelFamily)
}

// VerifyV3ProtocolTranscript verifies exec against spec using CausalSoDValidator when attached.
func VerifyV3ProtocolTranscript(spec nex.ProtocolSpecV3, exec nex.ProtocolV3Transcript, sodMgr *V3CausalSoDManager) error {
	if sodMgr != nil {
		return sodMgr.VerifyTranscriptAndProof(spec, exec)
	}
	if cv, ok := spec.SoDValidator.(*nex.CausalSoDValidator); ok {
		return cv.VerifyTranscriptAndProof(spec, exec)
	}
	return nex.VerifyProtocolV3Transcript(spec, exec)
}

type v3StageRuntime struct {
	spec         nex.StageSpec
	report       *nex.StageReport
	speculative  *nex.SpeculativeAttemptSet
	reviews      []nex.GradedReview
	seenReview   map[string]bool
	quorumStatus nex.QuorumStatus
	workerFamily string
}

// V3ProtocolSession manages live multi-stage execution of a nex.ProtocolSpecV3 DAG.
type V3ProtocolSession struct {
	mu          sync.Mutex
	spec        nex.ProtocolSpecV3
	specDigest  string
	sodMgr      *V3CausalSoDManager
	stages      map[string]*v3StageRuntime
	stageOrder  []string
	reached     map[string]bool
	transitions []nex.StageTransitionRecord
	seenTrans   map[string]bool
}

// NewV3ProtocolSession validates spec, binds sodMgr, seeds SpeculativeAttemptSets, and initializes reachability.
func NewV3ProtocolSession(spec nex.ProtocolSpecV3, sodMgr *V3CausalSoDManager) (*V3ProtocolSession, error) {
	specCopy := spec
	if sodMgr != nil {
		if specCopy.SoDValidator == nil {
			specCopy.SoDValidator = sodMgr.Validator()
		} else if cv, ok := specCopy.SoDValidator.(*nex.CausalSoDValidator); !ok || cv.Graph() != sodMgr.Graph() {
			return nil, fmt.Errorf("%w: spec.SoDValidator does not match V3CausalSoDManager", nex.ErrProtocolV3SoD)
		}
		if err := sodMgr.EnsureSpecStages(specCopy); err != nil {
			return nil, err
		}
	}
	if err := specCopy.Validate(); err != nil {
		return nil, err
	}
	specDigest, err := specCopy.Digest()
	if err != nil {
		return nil, err
	}

	stages := make(map[string]*v3StageRuntime, len(specCopy.Stages))
	order := make([]string, 0, len(specCopy.Stages))
	explicitEntries := make([]string, 0, len(specCopy.Stages))
	hasIncoming := make(map[string]bool, len(specCopy.Stages))
	for _, tr := range specCopy.Transitions {
		hasIncoming[tr.To] = true
	}

	for _, st := range specCopy.Stages {
		order = append(order, st.ID)
		rt := &v3StageRuntime{spec: st, seenReview: make(map[string]bool)}
		if st.Kind == nex.StageKindSpeculative || st.MaxSpeculativeAttempts > 0 {
			set, err := nex.NewSpeculativeAttemptSetForSpec(specCopy, st.ID)
			if err != nil {
				return nil, err
			}
			rt.speculative = set
		}
		stages[st.ID] = rt
		if st.Entry {
			explicitEntries = append(explicitEntries, st.ID)
		}
	}

	reached := make(map[string]bool, len(specCopy.Stages))
	if len(explicitEntries) > 0 {
		for _, id := range explicitEntries {
			reached[id] = true
		}
	} else {
		for _, st := range specCopy.Stages {
			if !hasIncoming[st.ID] {
				reached[st.ID] = true
				break
			}
		}
	}

	return &V3ProtocolSession{
		spec:       specCopy,
		specDigest: specDigest,
		sodMgr:     sodMgr,
		stages:     stages,
		stageOrder: order,
		reached:    reached,
		seenTrans:  make(map[string]bool),
	}, nil
}

// Spec returns the validated ProtocolSpecV3 bound to this session.
func (s *V3ProtocolSession) Spec() nex.ProtocolSpecV3 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.spec
}

// SpecDigest returns the canonical SHA-256 spec.Digest() pinned across this session.
func (s *V3ProtocolSession) SpecDigest() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.specDigest
}

func withSpeculativeStage[T any](s *V3ProtocolSession, stageID string, requireReached bool, notSpecMsg string, fn func(*v3StageRuntime) (T, error)) (T, error) {
	var zero T
	s.mu.Lock()
	defer s.mu.Unlock()
	rt, ok := s.stages[stageID]
	if !ok || (requireReached && !s.reached[stageID]) {
		return zero, nex.ErrProtocolV3Stage
	}
	if rt.speculative == nil {
		return zero, fmt.Errorf("%w: stage %q %s", nex.ErrSpeculativeAttempt, stageID, notSpecMsg)
	}
	return fn(rt)
}

// SpeculativeSet returns the stage's SpeculativeAttemptSet if configured.
func (s *V3ProtocolSession) SpeculativeSet(stageID string) (*nex.SpeculativeAttemptSet, error) {
	return withSpeculativeStage(s, stageID, false, "is not configured for speculative hedging", func(rt *v3StageRuntime) (*nex.SpeculativeAttemptSet, error) {
		return rt.speculative, nil
	})
}

// RegisterSpeculativeAttempt registers a parallel worker hedging attempt on stageID.
func (s *V3ProtocolSession) RegisterSpeculativeAttempt(stageID string, worker nex.Identity, attemptID, modelFamily string) (nex.SpeculativeAttempt, error) {
	return withSpeculativeStage(s, stageID, true, "is not speculative", func(rt *v3StageRuntime) (nex.SpeculativeAttempt, error) {
		att, err := rt.speculative.RegisterAttempt(worker, attemptID, strings.ToLower(strings.TrimSpace(modelFamily)))
		if err == nil && s.sodMgr != nil {
			err = s.sodMgr.AdmitWorker(stageID, att.WorkerID)
		}
		return att, err
	})
}

// SubmitSpeculativeReport records a worker's signed report digest for attemptID.
func (s *V3ProtocolSession) SubmitSpeculativeReport(stageID string, worker nex.Identity, attemptID, reportDigest, summary string) (nex.SpeculativeAttempt, error) {
	return withSpeculativeStage(s, stageID, true, "is not speculative", func(rt *v3StageRuntime) (nex.SpeculativeAttempt, error) {
		return rt.speculative.SubmitAttemptReport(worker, attemptID, reportDigest, summary)
	})
}

// CommitSpeculativeWinner commits the single winning attempt via an independent decider.
func (s *V3ProtocolSession) CommitSpeculativeWinner(stageID string, decider nex.Identity, attemptID, reason string, committedAt int64) (nex.SpeculativeWinnerCommitment, error) {
	return withSpeculativeStage(s, stageID, true, "is not speculative", func(rt *v3StageRuntime) (nex.SpeculativeWinnerCommitment, error) {
		win, err := rt.speculative.CommitSpeculativeWinner(decider, attemptID, reason, committedAt)
		if err != nil {
			return nex.SpeculativeWinnerCommitment{}, err
		}
		for _, att := range rt.speculative.Snapshot().Attempts {
			if att.AttemptID == win.AttemptID {
				rt.workerFamily = strings.ToLower(strings.TrimSpace(att.ModelFamily))
				break
			}
		}
		if s.sodMgr != nil {
			if err := s.sodMgr.AdmitDecider(stageID, win.DeciderID); err != nil {
				return nex.SpeculativeWinnerCommitment{}, err
			}
		}
		return win, nil
	})
}

func (s *V3ProtocolSession) pruneAttemptLocked(rt *v3StageRuntime, stageID string, decider nex.Identity, attemptID, reason string, prunedAt int64) (nex.SpeculativePruneReceipt, error) {
	receipt, err := rt.speculative.PruneSpeculativeLoser(decider, attemptID, reason, prunedAt)
	if err == nil && s.sodMgr != nil {
		err = s.sodMgr.AdmitDecider(stageID, receipt.DeciderID)
	}
	return receipt, err
}

// PruneSpeculativeLoser permanently prunes a losing or falsified hedging attempt (decider-only).
func (s *V3ProtocolSession) PruneSpeculativeLoser(stageID string, decider nex.Identity, attemptID, reason string, prunedAt int64) (nex.SpeculativePruneReceipt, error) {
	return withSpeculativeStage(s, stageID, true, "is not speculative", func(rt *v3StageRuntime) (nex.SpeculativePruneReceipt, error) {
		return s.pruneAttemptLocked(rt, stageID, decider, attemptID, reason, prunedAt)
	})
}

// PruneRemainingSpeculativeLosers prunes all un-committed, un-pruned attempts once a winner is committed.
func (s *V3ProtocolSession) PruneRemainingSpeculativeLosers(stageID string, decider nex.Identity, reason string, prunedAt int64) ([]nex.SpeculativePruneReceipt, error) {
	return withSpeculativeStage(s, stageID, true, "is not speculative", func(rt *v3StageRuntime) ([]nex.SpeculativePruneReceipt, error) {
		snap := rt.speculative.Snapshot()
		if snap.Winner == nil {
			return nil, fmt.Errorf("%w: cannot prune remaining losers before winner is committed", nex.ErrSpeculativeAttempt)
		}
		var receipts []nex.SpeculativePruneReceipt
		for _, att := range snap.Attempts {
			if att.Status == nex.AttemptCommitted || att.Status == nex.AttemptPruned {
				continue
			}
			rec, err := s.pruneAttemptLocked(rt, stageID, decider, att.AttemptID, reason, prunedAt)
			if err != nil {
				return nil, err
			}
			receipts = append(receipts, rec)
		}
		return receipts, nil
	})
}

// SubmitStageReport signs and admits a worker's StageReport on stageID.
func (s *V3ProtocolSession) SubmitStageReport(worker nex.Identity, stageID, reportDigest, summary, modelFamily string, submittedAt int64) (nex.StageReport, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rt, ok := s.stages[stageID]
	if !ok || !s.reached[stageID] {
		return nex.StageReport{}, nex.ErrProtocolV3Stage
	}
	if rt.report != nil {
		return nex.StageReport{}, fmt.Errorf("%w: stage %q already has a StageReport", nex.ErrProtocolV3Transcript, stageID)
	}
	fam := strings.ToLower(strings.TrimSpace(modelFamily))
	rep, err := nex.SignStageReport(worker, nex.StageReport{
		ProtocolID:  s.spec.ProtocolID,
		SpecDigest:  s.specDigest,
		StageID:     stageID,
		ModelFamily: fam,
		Digest:      reportDigest,
		Summary:     summary,
		SubmittedAt: submittedAt,
	})
	if err != nil {
		return nex.StageReport{}, err
	}
	if len(rt.spec.AllowedWorkers) > 0 && !slices.Contains(rt.spec.AllowedWorkers, rep.WorkerID) {
		return nex.StageReport{}, nex.ErrProtocolV3Transcript
	}
	if rt.speculative != nil {
		snap := rt.speculative.Snapshot()
		if snap.Winner == nil || snap.Winner.WorkerID != rep.WorkerID || snap.Winner.ReportDigest != rep.Digest {
			return nex.StageReport{}, nex.ErrProtocolV3Transcript
		}
	}
	if s.sodMgr != nil {
		if err := s.sodMgr.AdmitStageReport(s.spec, rep); err != nil {
			return nex.StageReport{}, err
		}
	}
	rt.report = &rep
	if fam != "" {
		rt.workerFamily = fam
	}
	return rep, nil
}

func (rt *v3StageRuntime) expectedReviewTargetLocked() (string, error) {
	if rt.speculative != nil {
		snap := rt.speculative.Snapshot()
		if snap.Winner == nil {
			return "", nex.ErrProtocolV3Review
		}
		return snap.Winner.ReportDigest, nil
	}
	if rt.report != nil {
		return rt.report.Digest, nil
	}
	if len(rt.reviews) > 0 {
		return rt.reviews[0].TargetDigest, nil
	}
	return "", nil
}

func (rt *v3StageRuntime) hasStageWorkerOverlap(actorID string) bool {
	return (rt.report != nil && rt.report.WorkerID == actorID) ||
		(rt.speculative != nil && slices.ContainsFunc(rt.speculative.Snapshot().Attempts, func(att nex.SpeculativeAttempt) bool {
			return att.WorkerID == actorID
		}))
}

// SubmitGradedReview verifies rev against target/challenge/witnesses/SoD and evaluates WitnessQuorum.
func (s *V3ProtocolSession) SubmitGradedReview(rev nex.GradedReview) (nex.QuorumEvaluation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rt, ok := s.stages[rev.StageID]
	if !ok || !s.reached[rev.StageID] {
		return nex.QuorumEvaluation{}, nex.ErrProtocolV3Stage
	}
	if rev.ProtocolID != s.spec.ProtocolID || rt.seenReview[rev.ReviewerID] {
		return nex.QuorumEvaluation{}, nex.ErrProtocolV3Review
	}
	expectedTarget, err := rt.expectedReviewTargetLocked()
	if err != nil {
		return nex.QuorumEvaluation{}, err
	}
	if err := verifyV3GradedReview(s.spec, rt.spec, participantMap(s.spec.Participants), true, expectedTarget, rev); err != nil {
		return nex.QuorumEvaluation{}, err
	}
	if rt.hasStageWorkerOverlap(rev.ReviewerID) {
		return nex.QuorumEvaluation{}, nex.ErrProtocolV3SoD
	}
	candidateReviews := append(slices.Clone(rt.reviews), rev)
	eval, err := evalV3StageQuorum(rt.spec.Quorum, effectiveV3ReviewPolicy(s.spec, rt.spec), candidateReviews, rt.workerFamily)
	if err != nil {
		return nex.QuorumEvaluation{}, err
	}
	if s.sodMgr != nil {
		if err := s.sodMgr.AdmitGradedReview(s.spec, rev); err != nil {
			return nex.QuorumEvaluation{}, err
		}
	}
	rt.reviews, rt.seenReview[rev.ReviewerID], rt.quorumStatus = candidateReviews, true, eval.Status
	return eval, nil
}

// AuthorizeRemediationTransition authorizes a cross-generation remediation transition on V3CausalSoDManager.
func (s *V3ProtocolSession) AuthorizeRemediationTransition(fromStageID string, target *nex.StageArtifactEvent, auth nex.RemediationAuthorization) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sodMgr == nil {
		return fmt.Errorf("%w: V3CausalSoDManager required for remediation authorization", nex.ErrDissentSeizeViolation)
	}
	return s.sodMgr.AuthorizeRemediation(fromStageID, target, auth)
}

func canTransitionStage(rt *v3StageRuntime, normCond nex.TransitionCondition) bool {
	hasWinner := rt.speculative != nil && rt.speculative.Snapshot().Winner != nil
	hasReport := rt.report != nil
	switch normCond {
	case nex.TransitionAlways:
		return true
	case nex.TransitionOnAccepted:
		return (rt.spec.Quorum != nil && rt.quorumStatus == nex.QuorumAccepted) || (rt.spec.Quorum == nil && (hasReport || hasWinner))
	case nex.TransitionOnRejected:
		return rt.quorumStatus == nex.QuorumRejected
	case nex.TransitionOnWinnerCommit:
		return hasWinner
	default:
		return false
	}
}

// TransitionStage validates transition rules, signs StageTransitionRecord, and advances reachability.
func (s *V3ProtocolSession) TransitionStage(decider nex.Identity, fromStage, toStage string, cond nex.TransitionCondition, timestamp int64) (nex.StageTransitionRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.reached[fromStage] {
		return nex.StageTransitionRecord{}, nex.ErrProtocolV3Transition
	}
	rt, ok := s.stages[fromStage]
	if !ok {
		return nex.StageTransitionRecord{}, nex.ErrProtocolV3Stage
	}
	if _, okTo := s.stages[toStage]; !okTo {
		return nex.StageTransitionRecord{}, nex.ErrProtocolV3Stage
	}
	normCond := cond
	if normCond == "" {
		normCond = nex.TransitionOnAccepted
	}
	declared := slices.ContainsFunc(s.spec.Transitions, func(rule nex.TransitionRule) bool {
		rc := rule.Condition
		if rc == "" {
			rc = nex.TransitionOnAccepted
		}
		return rule.From == fromStage && rule.To == toStage && rc == normCond
	})
	transKey := fromStage + "->" + toStage + ":" + string(normCond)
	if !declared || s.seenTrans[transKey] || !canTransitionStage(rt, normCond) {
		return nex.StageTransitionRecord{}, nex.ErrProtocolV3Transition
	}
	tr, err := nex.SignStageTransition(decider, nex.StageTransitionRecord{
		ProtocolID: s.spec.ProtocolID, SpecDigest: s.specDigest,
		FromStage: fromStage, ToStage: toStage, Condition: normCond, Timestamp: timestamp,
	})
	if err != nil {
		return nex.StageTransitionRecord{}, err
	}
	if len(rt.spec.AllowedDeciders) > 0 && !slices.Contains(rt.spec.AllowedDeciders, tr.DeciderID) {
		return nex.StageTransitionRecord{}, nex.ErrProtocolV3Transition
	}
	if s.sodMgr != nil {
		if err := s.sodMgr.AdmitStageTransition(s.spec, tr); err != nil {
			return nex.StageTransitionRecord{}, err
		}
	}
	s.seenTrans[transKey], s.reached[toStage] = true, true
	s.transitions = append(s.transitions, tr)
	return tr, nil
}

// Transcript exports a detached ProtocolV3Transcript covering reached stages and transitions.
func (s *V3ProtocolSession) Transcript() nex.ProtocolV3Transcript {
	s.mu.Lock()
	defer s.mu.Unlock()
	stages := make([]nex.StageExecution, 0, len(s.stageOrder))
	for _, sid := range s.stageOrder {
		if !s.reached[sid] {
			continue
		}
		rt := s.stages[sid]
		exec := nex.StageExecution{
			StageID: sid,
			Reviews: slices.Clone(rt.reviews),
			Status:  rt.quorumStatus,
		}
		if rt.report != nil {
			cp := *rt.report
			cp.Signature = slices.Clone(rt.report.Signature)
			exec.Report = &cp
		}
		if rt.speculative != nil {
			snap := rt.speculative.Snapshot()
			exec.Speculative = &snap
		}
		stages = append(stages, exec)
	}
	trans := make([]nex.StageTransitionRecord, len(s.transitions))
	for i, t := range s.transitions {
		cp := t
		cp.Signature = slices.Clone(t.Signature)
		trans[i] = cp
	}
	return nex.ProtocolV3Transcript{ProtocolID: s.spec.ProtocolID, Stages: stages, Transitions: trans}
}

// VerifyTranscript runs pure offline VerifyProtocolV3Transcript + CausalSoD replay.
func (s *V3ProtocolSession) VerifyTranscript() error {
	s.mu.Lock()
	spec, sodMgr := s.spec, s.sodMgr
	s.mu.Unlock()
	return VerifyV3ProtocolTranscript(spec, s.Transcript(), sodMgr)
}

func findProtocolV3Stage(spec nex.ProtocolSpecV3, stageID string) (nex.StageSpec, bool) {
	for _, st := range spec.Stages {
		if st.ID == stageID {
			return st, true
		}
	}
	return nex.StageSpec{}, false
}

func effectiveV3ReviewPolicy(spec nex.ProtocolSpecV3, stSpec nex.StageSpec) nex.GradedReviewPolicy {
	if stSpec.ReviewPolicy != nil {
		return *stSpec.ReviewPolicy
	}
	return spec.ReviewPolicy
}

// IsWorkerActorInV3Spec reports whether actorID is declared in AllowedWorkers on stageID.
func IsWorkerActorInV3Spec(spec nex.ProtocolSpecV3, stageID, actorID string) bool {
	if stSpec, ok := findProtocolV3Stage(spec, stageID); ok {
		return slices.Contains(stSpec.AllowedWorkers, actorID)
	}
	return false
}

// BuildV3SingleStageReviewSpec constructs and validates a single-stage ProtocolSpecV3.
func BuildV3SingleStageReviewSpec(
	protocolID, nonce, purpose, stageID string,
	participants []nex.Public,
	workers, witnesses, deciders []string,
	quorum nex.WitnessQuorum,
	policy nex.GradedReviewPolicy,
	sodMgr *V3CausalSoDManager,
) (nex.ProtocolSpecV3, error) {
	qCopy := quorum
	spec := nex.ProtocolSpecV3{
		Version:      nex.ProtocolVersionV3,
		ProtocolID:   protocolID,
		Nonce:        nonce,
		Purpose:      purpose,
		Participants: slices.Clone(participants),
		Stages: []nex.StageSpec{{
			ID:               stageID,
			Kind:             nex.StageKindReview,
			Entry:            true,
			Terminal:         true,
			Quorum:           &qCopy,
			AllowedWorkers:   slices.Clone(workers),
			AllowedWitnesses: slices.Clone(witnesses),
			AllowedDeciders:  slices.Clone(deciders),
		}},
		ReviewPolicy: policy,
	}
	if sodMgr != nil {
		spec.SoDValidator = sodMgr.Validator()
	}
	if err := spec.Validate(); err != nil {
		return nex.ProtocolSpecV3{}, err
	}
	return spec, nil
}
