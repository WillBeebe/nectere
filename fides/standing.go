// Package fides summarizes independently pinned Nexum handoffs offline.
// Standing describes the supplied evidence. It grants no authority and cannot
// establish that a publisher disclosed every outcome for a public identity.
package fides

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/WillBeebe/nexum/v3/nex"
)

const Schema = "fides.standing/v1"

type Coverage string

const (
	Selected   Coverage = "selected"
	GoalScoped Coverage = "goal_scoped"
	Attested   Coverage = "attested"
)

// Pins are the verifier's independently authenticated expectations. A publisher's
// copy of the same fields inside an untrusted export cannot supply these pins.
type Pins struct {
	SubjectID     string          `json:"subject_id"`
	Handoffs      []HandoffPin    `json:"handoffs"`
	Appeals       []AppealPin     `json:"appeals,omitempty"`
	Goal          *GoalPin        `json:"goal,omitempty"`
	BindingHashes []string        `json:"binding_hashes,omitempty"`
	Attestation   *AttestationPin `json:"attestation,omitempty"`
}

type HandoffPin struct {
	TaskID     string `json:"task_id"`
	ResultHash string `json:"result_hash"`
}

type AppealPin struct {
	Case nex.AppealCase `json:"case"`
	Head string         `json:"head"`
}

type GoalPin struct {
	GoalID   string `json:"goal_id"`
	PlanHead string `json:"plan_head"`
}

// Receipts contains untrusted inputs. The transport must bound their size
// before decoding. The underlying bundles can contain sensitive text.
type Receipts struct {
	Handoffs    []nex.TaskHandoffV3
	Appeals     []nex.AppealProof
	Plan        *nex.GoalPlan
	Bindings    []IdentityBinding
	Attestation *CompletenessAttestation
}

// Standing counts finalized attempts attributed to SubjectID. Dissent and
// disputes overlap the three outcomes. Several appeals can concern one attempt.
// Only identifiers, digests, normalized provider families and counts leave the
// verifier. The sorted sets do not establish relationships across attempts.
type Standing struct {
	Schema             string          `json:"schema"`
	SubjectID          string          `json:"subject_id"`
	ReceiptSetRoot     string          `json:"receipt_set_root"`
	Coverage           Coverage        `json:"coverage"`
	Goal               *GoalPin        `json:"goal,omitempty"`
	BindingHashes      []string        `json:"binding_hashes,omitempty"`
	Attestation        *AttestationPin `json:"attestation,omitempty"`
	Accepted           uint64          `json:"accepted"`
	Rejected           uint64          `json:"rejected"`
	Incomplete         uint64          `json:"incomplete"`
	WithDissent        uint64          `json:"with_dissent"`
	Disputed           uint64          `json:"disputed"`
	AppealsUpheld      uint64          `json:"appeals_upheld"`
	AppealsRejected    uint64          `json:"appeals_rejected"`
	AppealsRemanded    uint64          `json:"appeals_remanded"`
	AppealsDeadlocked  uint64          `json:"appeals_deadlocked"`
	AppealsExpired     uint64          `json:"appeals_expired"`
	AppealsWithDissent uint64          `json:"appeals_with_dissent"`
	WitnessIDs         []string        `json:"witness_ids"`
	WitnessFamilies    []string        `json:"witness_families"`
	AuthorityIDs       []string        `json:"authority_ids"`
	EvidenceMethods    []string        `json:"evidence_methods"`
}

// ComputeStanding requires an exact match between the pins and the supplied
// proofs. A mixed-worker export is verified in full, then projected onto the
// requested worker. Nothing from an invalid batch is returned.
func ComputeStanding(pins Pins, receipts Receipts) (Standing, error) {
	if len(pins.Handoffs) == 0 || len(pins.Handoffs) != len(receipts.Handoffs) {
		return Standing{}, errors.New("fides: require one handoff for every pin and at least one handoff")
	}
	if (pins.Goal == nil) != (receipts.Plan == nil) {
		return Standing{}, errors.New("fides: goal pins and a signed plan must be supplied together")
	}
	if (pins.Attestation == nil) != (receipts.Attestation == nil) {
		return Standing{}, errors.New("fides: completeness attestation and independent pin must be supplied together")
	}

	expected := make(map[HandoffPin]bool, len(pins.Handoffs))
	for _, pin := range pins.Handoffs {
		if expected[pin] {
			return Standing{}, errors.New("fides: duplicate handoff pin")
		}
		expected[pin] = true
	}
	s := Standing{Schema: Schema, SubjectID: pins.SubjectID, Coverage: Selected}
	tasks := make(map[string]*history)
	facts := make(map[HandoffPin]nex.VerifiedEvidenceFact, len(receipts.Handoffs))
	var results []string
	for i, h := range receipts.Handoffs {
		pin := HandoffPin{TaskID: h.Claim.TaskID, ResultHash: nex.Hash(h.Result)}
		if !expected[pin] {
			return Standing{}, fmt.Errorf("fides: unexpected or repeated handoff %d", i+1)
		}
		delete(expected, pin)
		result, fact, err := nex.VerifyTaskHandoffV3(h, nex.TaskHandoffV3Pins{
			ExpectedTaskID:     pin.TaskID,
			ExpectedResultHash: pin.ResultHash,
		})
		if err != nil {
			return Standing{}, fmt.Errorf("fides: invalid handoff %d", i+1)
		}
		if tasks[pin.TaskID] == nil {
			tasks[pin.TaskID] = &history{generations: make(map[uint64]bool)}
		}
		if err := tasks[pin.TaskID].record(result); err != nil {
			return Standing{}, err
		}
		facts[pin] = fact
		results = append(results, pin.ResultHash)
	}
	subject, bindings, err := verifyBindings(pins.SubjectID, pins.BindingHashes, receipts.Bindings, receipts.Handoffs)
	if err != nil {
		return Standing{}, err
	}
	if len(subject) == 0 {
		return Standing{}, errors.New("fides: no verified handoff for the requested subject")
	}
	s.BindingHashes = bindings
	for i, h := range receipts.Handoffs {
		pin := HandoffPin{TaskID: h.Claim.TaskID, ResultHash: results[i]}
		if subject[pin] {
			s.observe(h, facts[pin])
		}
	}
	if pins.Goal != nil {
		goal := *pins.Goal
		if err := verifyCoverage(goal, *receipts.Plan, tasks); err != nil {
			return Standing{}, err
		}
		s.Coverage, s.Goal = GoalScoped, &goal
	}
	if err := checkAppealIndependence(pins.Appeals, receipts.Bindings); err != nil {
		return Standing{}, err
	}
	heads, err := s.observeAppeals(pins.Appeals, receipts.Appeals, subject)
	if err != nil {
		return Standing{}, err
	}
	// Result hashes commit to task, worker, generation and terminal protocol
	// head. The terminal Accord heads commit to the verified appeal cases.
	slices.Sort(results)
	slices.Sort(heads)
	s.ReceiptSetRoot = nex.Hash(struct {
		Domain, SubjectID string
		Goal              *GoalPin
		Results, Appeals  []string
		Bindings          []string `json:",omitempty"`
	}{"fides/receipt-set/v1", s.SubjectID, s.Goal, results, heads, bindings})
	s.WitnessIDs = sortedSet(s.WitnessIDs)
	s.WitnessFamilies = sortedSet(s.WitnessFamilies)
	s.AuthorityIDs = sortedSet(s.AuthorityIDs)
	s.EvidenceMethods = sortedSet(s.EvidenceMethods)
	// The independent signer commits to the underlying inventory. The
	// signature and its verifier-held checkpoint sit outside that commitment.
	if pins.Attestation != nil {
		pin := *pins.Attestation
		if err := checkAttestedScope(tasks, pins, receipts.Attestation.Attestor); err != nil {
			return Standing{}, err
		}
		if err := verifyAttestation(s, pin, *receipts.Attestation, receipts); err != nil {
			return Standing{}, err
		}
		s.Coverage, s.Attestation = Attested, &pin
	}
	return s, nil
}

// HandoffObservation summarizes one cryptographically verified Nexum V3 handoff
// for incremental local standing indexing. Like Standing, it exposes only
// identifiers, digests, normalized provider families, and outcome flags —
// never private report bodies or review text — and grants no authority.
type HandoffObservation struct {
	TaskID            string          `json:"task_id"`
	ResultHash        string          `json:"result_hash"`
	Generation        uint64          `json:"generation"`
	WorkerID          string          `json:"worker_id"`
	AuthorityID       string          `json:"authority_id"`
	Outcome           nex.TaskOutcome `json:"outcome"`
	ResolutionOutcome string          `json:"resolution_outcome,omitempty"`
	Breach            bool            `json:"breach,omitempty"`
	WithDissent       bool            `json:"with_dissent,omitempty"`
	WitnessIDs        []string        `json:"witness_ids"`
	WitnessFamilies   []string        `json:"witness_families"`
	EvidenceMethod    string          `json:"evidence_method,omitempty"`
}

// ObserveVerifiedHandoff replays and verifies a single Nexum V3 task handoff
// against its independently pinned task ID and result hash, returning a
// canonical, sanitized HandoffObservation. Tampered, unpinned, or mismatched
// handoffs fail closed with a zero observation and an error.
func ObserveVerifiedHandoff(h nex.TaskHandoffV3, pin HandoffPin) (HandoffObservation, error) {
	if strings.TrimSpace(pin.TaskID) == "" || strings.TrimSpace(pin.ResultHash) == "" {
		return HandoffObservation{}, errors.New("fides: handoff pin requires non-empty task_id and result_hash")
	}
	if h.Claim.TaskID != pin.TaskID || nex.Hash(h.Result) != pin.ResultHash {
		return HandoffObservation{}, errors.New("fides: handoff does not match pin")
	}
	result, fact, err := nex.VerifyTaskHandoffV3(h, nex.TaskHandoffV3Pins{
		ExpectedTaskID:     pin.TaskID,
		ExpectedResultHash: pin.ResultHash,
	})
	if err != nil {
		return HandoffObservation{}, fmt.Errorf("fides: invalid handoff: %w", err)
	}
	var scratch Standing
	scratch.observe(h, fact)
	methodHash := ""
	if len(scratch.EvidenceMethods) > 0 {
		methodHash = scratch.EvidenceMethods[0]
	}
	resOutcome := strings.ToLower(strings.TrimSpace(h.Terminal.ResolutionOutcome))
	return HandoffObservation{
		TaskID:            pin.TaskID,
		ResultHash:        pin.ResultHash,
		Generation:        h.Claim.Generation,
		WorkerID:          h.Claim.WorkerID,
		AuthorityID:       h.Task.Authority.ID(),
		Outcome:           result.Outcome,
		ResolutionOutcome: resOutcome,
		Breach:            resOutcome == "breach",
		WithDissent:       fact.HasWitnessDissent,
		WitnessIDs:        sortedSet(scratch.WitnessIDs),
		WitnessFamilies:   sortedSet(scratch.WitnessFamilies),
		EvidenceMethod:    methodHash,
	}, nil
}

// VerifyStanding recomputes all fields, including coverage and canonical order.
func VerifyStanding(standing Standing, pins Pins, receipts Receipts) error {
	want, err := ComputeStanding(pins, receipts)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(standing, want) {
		return errors.New("fides: standing differs from verified receipts")
	}
	return nil
}

func sortedSet(values []string) []string {
	if values == nil {
		return []string{}
	}
	slices.Sort(values)
	return slices.Compact(values)
}

// observe runs only after VerifyTaskHandoffV3 has replayed the signed V3 spec,
// transcript, and terminal binding, including role and SoD checks.
func (s *Standing) observe(h nex.TaskHandoffV3, fact nex.VerifiedEvidenceFact) {
	s.AuthorityIDs = append(s.AuthorityIDs, h.Task.Authority.ID())
	switch h.Result.Outcome {
	case nex.TaskAccepted:
		s.Accepted++
	case nex.TaskRejected:
		s.Rejected++
	case nex.TaskIncomplete:
		s.Incomplete++
	}
	if h.Result.Outcome == nex.TaskAccepted && h.Terminal.Manifest != nil && h.Terminal.Manifest.MethodHash != "" {
		s.EvidenceMethods = append(s.EvidenceMethods, h.Terminal.Manifest.MethodHash)
	}
	for _, stage := range h.Transcript.Stages {
		for _, rev := range stage.Reviews {
			s.WitnessIDs = append(s.WitnessIDs, rev.ReviewerID)
			if family := providerFamily(rev.ModelFamily); family != "" {
				s.WitnessFamilies = append(s.WitnessFamilies, family)
			}
		}
	}
	// VerifyTaskHandoffV3 already evaluates !rev.Approve || IsBlocking(effectivePolicy)
	// across every stage using each StageSpec's ReviewPolicy override.
	if fact.HasWitnessDissent {
		s.WithDissent++
	}
}

// Execution attestation metadata is optional and non-authoritative. Never
// republish arbitrary strings from provider fields as part of a standing.
func providerFamily(name string) string {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "google", "gemini":
		return "google"
	case "anthropic", "claude":
		return "anthropic"
	case "openai", "codex", "gpt":
		return "openai"
	case "composer":
		return "composer"
	case "", "auto", "default":
		return ""
	default:
		return "other"
	}
}
