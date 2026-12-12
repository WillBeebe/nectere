package runtime

import (
	"context"
	"github.com/WillBeebe/nectere/internal/swarm/model"
	"time"
)

// WatchSource returns detached observations. Neither port is invoked under a
// watchdog state mutex; the facade revalidates generation before applying work.
type WatchSource interface {
	Observe(context.Context, WatchRequest) WatchSnapshot
}
type WatchCommands interface {
	Apply(context.Context, WatchCommand) WatchResult
}
type WatchRequest struct{ WitnessStall, ActiveStall time.Duration }
type WatchSnapshot struct {
	Now                          time.Time
	HasActive, HasActiveChildren bool
	Members                      []WatchedMember
	PendingWakes                 []PendingWakeMember
	StalledReviews               []StalledReviewTask
	StalledActive                []StalledActiveTask
	ActiveLeaseKeys              map[string]bool
	RemoteTargets                map[string]RemoteObservation
	Peers                        []PeerObservation
}
type PeerObservation struct {
	PeerNumber, State string
	Online            bool
}
type RemoteObservation struct {
	Conversation, Peer  string
	Elapsed             time.Duration
	HasElapsed, Comlink bool
}

func RemoteObservationKey(swarm, member, task string) string {
	return swarm + ":" + member + ":" + task
}
func lookupStalledComlinkTarget(targets map[string]RemoteObservation, swarm, member, task, fallback string, _ time.Time) (string, string, time.Duration, bool, bool) {
	if r, ok := targets[RemoteObservationKey(swarm, member, task)]; ok {
		return r.Conversation, r.Peer, r.Elapsed, r.HasElapsed, r.Comlink
	}
	return fallback, "", 0, false, IsComlinkConvID(fallback)
}

type WatchCommandKind uint8

const (
	TouchSubtree WatchCommandKind = iota + 1
	TouchMember
	MarkAnneal
	RecordAttention
	RecordResolution
	ReconcileWake
	EscalateWitness
	RewakeWitness
	EscalateActive
	RecoverActive
	ModelRateLimited
	SupervisorStarted
	CancelRemote
	EnforceChildTTLs
	PeriodicMaintenance
)

// WatchCommand contains observations and a requested action, never mutation authority.
type WatchCommand struct {
	Kind                                                         WatchCommandKind
	SwarmID, Member, Conversation, Reason, ModelEnum, ModelLabel string
	Now                                                          time.Time
	StepCount                                                    uint32
	Attention                                                    model.AttentionEvent
	PermissionResolved, QuestionResolved                         bool
	PendingWake                                                  PendingWakeMember
	ReviewTask                                                   StalledReviewTask
	ActiveTask                                                   StalledActiveTask
	Witness                                                      StalledWitnessInfo
	RemoteCancel                                                 RemoteTaskCancelRequest
}
type WatchResult struct{ RemoteCancels []RemoteTaskCancelRequest }
type WatchedMember struct {
	SwarmID             string
	SwarmGoal           string
	MemberName          string
	ConvID              string
	PermissionPolicy    string
	WorkspaceURIs       []string
	StepAnnealCandidate bool
	AnnealStepThreshold uint32
}
type PendingWakeMember struct {
	SwarmID        string
	MemberName     string
	ConvID         string
	ModelEnum      string
	PendingWakeSeq uint64
	LastReadSeq    uint64
}
type StalledWitnessInfo struct {
	Name      string
	ConvID    string
	ModelEnum string
	Killed    bool
}
type StalledReviewTask struct {
	SwarmID             string
	TaskName            string
	Generation          uint64
	Assignee            string
	Digest              string
	Summary             string
	Criteria            string
	BoardSeq            uint64
	ReportedAt          time.Time
	CoordConvID         string
	CoordModel          string
	UnreviewedWitnesses []StalledWitnessInfo
}
type StalledActiveTask struct {
	SwarmID            string
	TaskName           string
	Generation         uint64
	Assignee           string
	AssigneeConvID     string
	AssigneeModel      string
	AssigneeLabel      string
	AssigneeKilled     bool
	Purpose            string
	Criteria           string
	BoardSeq           uint64
	CoordConvID        string
	CoordModel         string
	EmptyChildSwarmIDs []string
}
