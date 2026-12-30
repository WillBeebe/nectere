package lifecycle

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/modelguide/policy"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

// ClaimActor identifies an admission signer without exposing its private key.
type ClaimActor struct {
	Name   string
	Public nex.Public
}

type ClaimWitness struct {
	Name     string
	PublicID string
}

// ClaimCommit captures the identity, generation and dependency inputs selected
// under the aggregate lock. Signers and store handles belong to the adapter.
type ClaimCommit struct {
	TaskName, GoalID, TaskID             string
	Expected                             TaskVersion
	Height, WorkBy, ReturnBy, LeaseUntil uint64
	TokenLimit                           uint64
	Coordinator, Worker, SubleaseDecider nex.Public
	Participants                         []nex.Public
	AdmitActors                          []ClaimActor
	Witnesses                            []ClaimWitness
	RequiredWitnessIDs                   []string
	AllowedWitnessIDs                    []string
	RequiredFamilies                     int
	RequireStrictCrossFamily             bool
	DissentPolicy                        string
	ResolvedDependencies                 []nex.TaskDependency
	ParentLease                          *nex.ParentLeaseRef
	Envelope                             *nex.AttenuatedEnvelope
}

// ClaimReceipt is returned only after claim persistence and protocol admission
// and commitment have completed in their existing order.
type ClaimReceipt struct {
	Lease                nex.TaskLease
	ProtocolHead         string
	ResolvedDependencies []nex.TaskDependency
}

// ClaimTransition contains only the inputs needed to project a committed claim.
// Admission, path/resource reservations, board events and dispatch remain with
// the aggregate bridge during the migration.
type ClaimTransition struct {
	ModelGuide               policy.Advice
	PolicySHA                string
	ExpectedPolicySHA        string
	EnforceEligibility       bool
	ClaimModelSHA256         string
	Expected                 TaskVersion
	Assignee                 string
	Witnesses                []string
	DissentPolicy            string
	Height, WorkBy, ReturnBy uint64
	Receipt                  ClaimReceipt
	Now                      time.Time
}

func advicePopulated(a policy.Advice) bool {
	return a.Model != "" || a.Digest != "" || a.Reason != "" || a.Brief != "" ||
		a.Score != 0 || a.Work.Role != "" || a.Work.Tier != "" || a.Work.ReadOnly
}

func validateLifecycleEligibility(op string, enforce bool, expectedPolicySHA, policySHA string, advice *policy.Advice) error {
	expected := strings.TrimSpace(expectedPolicySHA)
	actual := strings.TrimSpace(policySHA)
	if expected != "" && actual != expected {
		return fmt.Errorf("%s rejected: eligibility policy_sha256 mismatch (got %q, want %q)", op, actual, expected)
	}
	if enforce {
		if advice == nil {
			return fmt.Errorf("%s rejected: missing model eligibility decision", op)
		}
		if !advice.Allowed {
			reason := strings.TrimSpace(advice.Reason)
			if reason == "" {
				reason = "not allowed"
			}
			return fmt.Errorf("%s rejected: model eligibility denied (%s)", op, reason)
		}
		return nil
	}
	if advice != nil && (advicePopulated(*advice) || actual != "") && !advice.Allowed {
		reason := strings.TrimSpace(advice.Reason)
		if reason == "" {
			reason = "not allowed"
		}
		return fmt.Errorf("%s rejected: model eligibility denied (%s)", op, reason)
	}
	return nil
}

type ClaimResult struct{ Task *model.TaskRecord }

// ApplyClaim returns detached state and rejects receipts against a changed task.
// The caller still validates the active swarm and operation reservation under
// the same aggregate lock before installing the returned record.
func ApplyClaim(current *model.TaskRecord, in ClaimTransition) (ClaimResult, error) {
	if !in.Expected.Matches(current) {
		name := ""
		if current != nil {
			name = current.Name
		}
		return ClaimResult{}, fmt.Errorf("task %q state changed concurrently during claim", name)
	}
	if in.Now.IsZero() {
		return ClaimResult{}, fmt.Errorf("claim transition requires an explicit timestamp")
	}
	if err := validateLifecycleEligibility(fmt.Sprintf("task %q claim", current.Name), in.EnforceEligibility, in.ExpectedPolicySHA, in.PolicySHA, &in.ModelGuide); err != nil {
		return ClaimResult{}, err
	}
	nextGen := in.Expected.Generation + 1
	if in.Receipt.Lease.Generation != nextGen || in.Receipt.Lease.TaskID != current.TaskID || in.Receipt.Lease.ProtocolID == "" || in.Receipt.ProtocolHead == "" {
		return ClaimResult{}, fmt.Errorf("task %q claim receipt does not match successor generation", current.Name)
	}
	rec := model.CloneTask(current)
	rec.ModelGuide = in.ModelGuide
	rec.ClaimModelSHA256 = in.ClaimModelSHA256
	rec.ReportModelStable = false
	rec.DissentPolicy = in.DissentPolicy
	if len(in.Receipt.ResolvedDependencies) > 0 {
		rec.PinnedDeps = slices.Clone(in.Receipt.ResolvedDependencies)
	}
	rec.Assignee = in.Assignee
	rec.RequiredWitnesses = slices.Clone(in.Witnesses)
	rec.Generation = nextGen
	rec.ProtocolID = in.Receipt.Lease.ProtocolID
	rec.ProtocolHead = in.Receipt.ProtocolHead
	rec.Lease = model.CloneNexTaskLease(&in.Receipt.Lease)
	rec.AttemptHeight = in.Height + 1
	rec.WorkByHeight = in.WorkBy
	rec.ReturnByHeight = in.ReturnBy
	SetTaskStatus(rec, model.TaskStatusActive, in.Now)
	rec.PendingReclaim = nil
	rec.Reviews = nil
	rec.ChallengeCount = 0
	if nextGen > 1 {
		rec.Artifacts = make(map[string]nex.ArtifactRef)
	}
	rec.ReportHash = ""
	rec.ReportOutcome = ""
	rec.WitnessWakeSkipped = false
	rec.ReportSummary = ""
	rec.ReportedAt = nil
	rec.ResolutionOutcome = ""
	rec.ResolutionReason = ""
	rec.ReviewSubjectDigest = ""
	rec.ReviewSlotSettlementDigest = ""
	rec.ReviewSlotState = nil
	rec.UpdatedAt = in.Now
	return ClaimResult{Task: rec}, nil
}
