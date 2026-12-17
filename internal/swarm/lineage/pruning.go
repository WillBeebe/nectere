package lineage

import (
	"slices"
	"sort"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm/model"
)

// OrderByDepthDesc sorts items bottom-up (deepest first, breaking ties by
// descending ID) so nested children tear down or expire before their parents.
func OrderByDepthDesc[T any](items []T, depth func(T) int, id func(T) string) {
	sort.Slice(items, func(i, j int) bool {
		di, dj := depth(items[i]), depth(items[j])
		if di != dj {
			return di > dj
		}
		return id(items[i]) > id(items[j])
	})
}

// CheckHardDeadlineExpired reports whether a parsed RFC3339Nano wall-clock
// deadline is at or before now.
func CheckHardDeadlineExpired(deadlineStr string, now time.Time) bool {
	if deadlineStr == "" {
		return false
	}
	dl, err := time.Parse(time.RFC3339Nano, deadlineStr)
	if err != nil {
		return false
	}
	return !now.Before(dl)
}

// EvaluateChildTTLExpiration decides whether a child swarm should be pruned
// due to hard wall-clock deadline ("ttl_expired") or pause-aware inactivity
// ("idle_ttl_expired"). Hard deadlines take precedence over idle TTL checks.
func EvaluateChildTTLExpiration(deadlineStr string, idleTTLSec int, now time.Time, checkIdleExpired func(idleTTL time.Duration) bool) (reason string, expired bool) {
	if CheckHardDeadlineExpired(deadlineStr, now) {
		return "ttl_expired", true
	}
	if idleTTLSec > 0 && checkIdleExpired != nil {
		if checkIdleExpired(time.Duration(idleTTLSec) * time.Second) {
			return "idle_ttl_expired", true
		}
	}
	return "", false
}

// AdmissionQueueState captures detached facts used to decide whether a child
// swarm is purely admission-queued and should pause its idle TTL clock.
type AdmissionQueueState struct {
	HasActiveTask        bool
	HasQueuedTask        bool
	HasReadyUnclaimed    bool
	HasIdleComlinkWorker bool
	TreeAtConcurrentCap  bool
	LocalAtActiveCap     bool
	QuotaConstrained     bool
	BucketHasWaiters     bool
}

// IsPurelyAdmissionQueued reports whether a child swarm has zero active tasks
// and at least one task blocked strictly on admission, gate/path wait, or
// local/tree capacity limits. Idle remote Comlink workers bypass local-host
// active/AIMD caps.
func IsPurelyAdmissionQueued(s AdmissionQueueState) bool {
	in := DefaultDecidePruningPolicyInput()
	in.Mode = "queued"
	if s.HasActiveTask {
		in.HasActiveTask = 1
	}
	if s.HasQueuedTask {
		in.HasQueuedTask = 1
	}
	if s.HasReadyUnclaimed {
		in.HasReadyUnclaimed = 1
	}
	if s.TreeAtConcurrentCap {
		in.TreeAtConcurrentCap = 1
	}
	if s.HasIdleComlinkWorker {
		in.HasIdleComlinkWorker = 1
	}
	if s.LocalAtActiveCap {
		in.LocalAtActiveCap = 1
	}
	if s.QuotaConstrained {
		in.QuotaConstrained = 1
	}
	if s.BucketHasWaiters {
		in.BucketHasWaiters = 1
	}
	res, err := DecidePruningPolicy(in)
	return err == nil && res.Queued == "yes"
}

// SelectOpenTasksForPartialClose returns ordered task names that still hold a
// lease in active, reported, or reviewed state and should be closed incomplete
// when pruning with keepPartial=true.
func SelectOpenTasksForPartialClose(snap *model.SwarmSnapshot) []string {
	if snap == nil {
		return nil
	}
	var out []string
	for _, tn := range snap.TaskOrder {
		t := snap.Tasks[tn]
		if t != nil && t.Lease != nil && (t.Status == model.TaskStatusActive || t.Status == model.TaskStatusReported || t.Status == model.TaskStatusReviewed) {
			out = append(out, tn)
		}
	}
	return out
}

// SharedVerifierRelease records how many unreviewed in-flight reviews on a
// pruned swarm must be decremented from a shared verifier pool entry.
type SharedVerifierRelease struct {
	Name          string
	InFlightDelta int
}

// PruneTeardownPlan is the detached teardown classification for a pruned swarm.
type PruneTeardownPlan struct {
	ParentSwarmID          string
	ParentTaskName         string
	ParentMember           string
	VerifierPoolSwarmID    string
	AcceptedTasks          int
	AllConvIDs             []string
	OwnedMembers           []*model.MemberRecord
	SharedVerifierReleases []SharedVerifierRelease
}

// PlanPruneTeardown classifies members of a swarm being pruned into owned
// members (to archive/cancel/remove worktrees) vs shared/inherited members
// (never killed, with pool verifier in-flight counts adjusted).
func PlanPruneTeardown(snap *model.SwarmSnapshot, sharedConvIDs map[string]bool) PruneTeardownPlan {
	var plan PruneTeardownPlan
	if snap == nil {
		return plan
	}
	if snap.Lineage != nil {
		plan.ParentSwarmID = snap.Lineage.ParentSwarmID
		plan.ParentTaskName = snap.Lineage.ParentTaskName
		plan.ParentMember = snap.Lineage.ParentMember
		plan.VerifierPoolSwarmID = snap.Lineage.VerifierPoolSwarmID
	}
	for _, t := range snap.Tasks {
		if t != nil && t.Status == model.TaskStatusAccepted {
			plan.AcceptedTasks++
		}
	}
	memberNames := make([]string, 0, len(snap.Members))
	for name := range snap.Members {
		memberNames = append(memberNames, name)
	}
	sort.Strings(memberNames)

	for _, name := range memberNames {
		mem := snap.Members[name]
		if mem == nil {
			continue
		}
		if mem.ConversationID != "" {
			plan.AllConvIDs = append(plan.AllConvIDs, mem.ConversationID)
		}
		if mem.Name == model.RoleCoordinator || mem.State == model.MemberStateKilled {
			continue
		}
		isShared := mem.Inherited || sharedConvIDs[mem.ConversationID]
		if isShared {
			if plan.VerifierPoolSwarmID != "" && mem.Role == model.RoleVerifier {
				inFlightHere := countUnreviewedInFlight(snap.Tasks, mem.Name)
				if inFlightHere > 0 {
					plan.SharedVerifierReleases = append(plan.SharedVerifierReleases, SharedVerifierRelease{
						Name:          mem.Name,
						InFlightDelta: inFlightHere,
					})
				}
			}
			continue
		}
		plan.OwnedMembers = append(plan.OwnedMembers, model.CloneMember(mem))
	}
	return plan
}

func countUnreviewedInFlight(tasks map[string]*model.TaskRecord, witnessName string) int {
	n := 0
	for _, t := range tasks {
		if t != nil &&
			(t.Status == model.TaskStatusActive || t.Status == model.TaskStatusReported || t.Status == model.TaskStatusReviewed) &&
			slices.Contains(t.RequiredWitnesses, witnessName) &&
			!slices.ContainsFunc(t.Reviews, func(r model.ReviewRecord) bool { return r.Witness == witnessName }) {
			n++
		}
	}
	return n
}

// ResolveMultiSwarmWakeMode computes the effective wake mode for a single
// membership during MarkWaitMulti. Dual-enrolled worker/child-coordinators
// receive WakeModeEvents on child swarms and WakeModeMentions on parent swarms.
func ResolveMultiSwarmWakeMode(cm model.ConvMembership, hasChildCoord bool, modeOverride string) string {
	in := DefaultDecidePruningPolicyInput()
	in.Mode = "wake_mode"
	if hasChildCoord {
		in.HasChildCoord = 1
	}
	if cm.Depth > 0 {
		in.HasDepth = 1
	}
	if len(cm.Role) <= 2048 {
		ok := true
		for i := 0; i < len(cm.Role); i++ {
			if cm.Role[i] < 0x20 || cm.Role[i] > 0x7E {
				ok = false
				break
			}
		}
		if ok {
			in.Role = cm.Role
		} else {
			in.Role = "__invalid__"
		}
	} else {
		in.Role = "__invalid__"
	}
	if modeOverride != "" {
		in.HasOverride = 1
	}
	res, err := DecidePruningPolicy(in)
	if err != nil {
		return model.WakeModeMentions
	}
	switch res.WakeMode {
	case "override":
		return modeOverride
	case "events":
		return model.WakeModeEvents
	default:
		return model.WakeModeMentions
	}
}
