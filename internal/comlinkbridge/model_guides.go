package comlinkbridge

import (
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
)

// Send the source digest and task classification, never a second executable
// program. Each host independently evaluates its own installed guide.
func dispatchGuide(op *remoteOpMessage, a modelguide.Advice) {
	if a.Model == "" || a.Model == "default" || !a.Allowed {
		return
	}
	op.GuideDigest = a.Digest
	op.GuideID = a.Model
	op.GuideRole = a.Work.Role
	op.GuideTier = a.Work.Tier
}

func inboundGuide(op remoteOpMessage, resolved lsclient.ResolvedModel, review bool) modelguide.Advice {
	work := modelguide.Classify("worker", op.CostTier, op.ReadOnly, op.TaskName, op.Purpose)
	if op.GuideDigest != "" {
		work.Role = op.GuideRole
		work.Tier = op.GuideTier
	}
	if review {
		work.Role = "review"
		work.ReadOnly = true
	}
	// A remote catalog can resolve a host alias to a different checkpoint.
	// Validate the requested policy independently, then check the actual
	// execution model and use its brief. Never import an untrusted brief.
	if op.GuideDigest != "" {
		requested := modelguide.Evaluate(op.GuideID, work)
		if requested.Model != op.GuideID || requested.Digest != op.GuideDigest {
			return modelguide.Advice{Reason: "Model guide revision differs between hosts. Check the installed collection."}
		}
		if !requested.Allowed {
			return requested
		}
	}
	id := modelguide.Match(resolved.Enum, resolved.Label)
	if resolved.Enum == "" && resolved.Label == "" {
		id = modelguide.Match(op.ModelEnum, op.ModelLabel, op.ModelRequested)
	}
	return modelguide.Evaluate(id, work)
}
