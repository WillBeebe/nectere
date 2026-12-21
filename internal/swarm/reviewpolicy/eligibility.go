package reviewpolicy

import (
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

// ValidateAssignment applies equally to new reviews and challenge amendments.
func ValidateAssignment(task *model.TaskRecord, caller string) error {
	if task.Status != model.TaskStatusReported && task.Status != model.TaskStatusReviewed {
		return fmt.Errorf("task %q has no reported work to review (status=%s)", task.Name, task.Status)
	}
	if task.Assignee == caller {
		return fmt.Errorf("nexum independence violation: @%s cannot witness-review its own task %q", caller, task.Name)
	}
	if !slices.Contains(task.RequiredWitnesses, caller) {
		return fmt.Errorf("@%s is not an assigned witness for task %q (witnesses: %v)", caller, task.Name, task.RequiredWitnesses)
	}
	return nil
}

// IdentityFacts are derived by the aggregate's lineage/role owners. Policy
// consumes their facts and cannot traverse live swarms or access identities.
type IdentityFacts struct {
	Role                              string
	RestrictedRole, CrossTreeDisjoint bool
}

func ValidateIdentity(taskName, caller string, facts IdentityFacts) error {
	if facts.RestrictedRole {
		return fmt.Errorf("nexum independence violation: %s @%s cannot submit witness review on task %q", facts.Role, caller, taskName)
	}
	if !facts.CrossTreeDisjoint {
		return fmt.Errorf("nexum independence violation: witness @%s overlaps worker, fork lineage, or ancestor identity on task %q", caller, taskName)
	}
	return nil
}

func NormalizeSeverity(raw string) (nex.ReviewSeverity, error) {
	severity := nex.ReviewSeverity(strings.ToLower(strings.TrimSpace(raw)))
	if !severity.Valid() {
		return "", fmt.Errorf("%w: unsupported severity %q (want advisory, minor, major, critical, or blocking)", nex.ErrProtocolV3Review, raw)
	}
	return severity, nil
}

type GradedInput struct {
	RequestedVersion, TaskVersion, SwarmVersion int
	Severity                                    nex.ReviewSeverity
	Score                                       float64
	ChallengeDigest                             string
	Dissent                                     bool
}

func NormalizeGradedInput(in GradedInput) (version int, severity nex.ReviewSeverity, err error) {
	if math.IsNaN(in.Score) || math.IsInf(in.Score, 0) || in.Score < 0 || in.Score > 1 {
		return 0, "", fmt.Errorf("review_score %v out of [0,1]", in.Score)
	}
	if strings.TrimSpace(string(in.Severity)) != "" {
		severity, err = NormalizeSeverity(string(in.Severity))
		if err != nil {
			return 0, "", err
		}
	}
	version = in.RequestedVersion
	if version != 0 && version != model.ProtocolVersionV3 {
		return 0, "", fmt.Errorf("unsupported review protocol_version %d (want 3)", in.RequestedVersion)
	}
	if version == 0 {
		if in.TaskVersion != 0 && in.TaskVersion != model.ProtocolVersionV3 {
			return 0, "", fmt.Errorf("unsupported task review protocol_version %d (want 3)", in.TaskVersion)
		}
		if in.SwarmVersion != 0 && in.SwarmVersion != model.ProtocolVersionV3 {
			return 0, "", fmt.Errorf("unsupported swarm review protocol_version %d (want 3)", in.SwarmVersion)
		}
		if in.TaskVersion == model.ProtocolVersionV3 {
			version = model.ProtocolVersionV3
		} else if in.SwarmVersion == model.ProtocolVersionV3 {
			version = model.ProtocolVersionV3
		}
	}
	if severity != "" || in.Score > 0 || strings.TrimSpace(in.ChallengeDigest) != "" {
		version = model.ProtocolVersionV3
	}
	if severity == nex.SeverityBlocking && !in.Dissent {
		return 0, "", fmt.Errorf("%w: blocking review_severity requires dissent=true", nex.ErrProtocolV3Review)
	}
	return version, severity, nil
}
