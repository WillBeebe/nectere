package swarm

import (
	"errors"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
)

// ErrHoldGrant indicates that a proposed hold no longer has live authority.
var ErrHoldGrant = errors.New("missing, expired, stale or consumed hold grant")

// HoldGrant authorizes one attempt at the exact prepared hold. Copies share
// the same use. It is local to a live manager and cannot be persisted.
type HoldGrant struct{ grant *preparedHold }

func (HoldGrant) MarshalJSON() ([]byte, error) { return nil, ErrHoldGrant }
func (*HoldGrant) UnmarshalJSON([]byte) error  { return ErrHoldGrant }

type preparedHold struct {
	manager            *Manager
	swarm              *liveSwarm
	request            HoldTaskRequest
	caller             lifecycle.EnrollmentObservation
	taskID             string
	specRevision       int
	version            lifecycle.TaskVersion
	updatedAt, expires time.Time
	spent              atomic.Bool
}

// PrepareHold checks current authority without holding a reservation over
// the conversation. An intervening task edit invalidates the observation.
func (m *Manager) PrepareHold(req HoldTaskRequest, expires time.Time) (*HoldGrant, error) {
	if m == nil || m.closing.Load() || req.DryRun || req.SwarmID == "" ||
		req.TaskName == "" || req.TaskName != sanitizeName(req.TaskName) || !time.Now().Before(expires) {
		return nil, ErrHoldGrant
	}
	ls, caller, rec, err := m.lockHoldTarget(req)
	if err != nil {
		return nil, err
	}
	defer ls.mu.Unlock()
	g := &preparedHold{
		manager: m, swarm: ls, request: req,
		caller: lifecycle.ObserveEnrollment(ls.aggregate.Member(caller)),
		taskID: rec.TaskID, specRevision: rec.SpecRevision,
		version: lifecycle.VersionOf(rec), updatedAt: rec.UpdatedAt, expires: expires,
	}
	if !g.current(ls, caller, rec, time.Now()) {
		return nil, ErrHoldGrant
	}
	return &HoldGrant{grant: g}, nil
}

// Caller holds ls.mu through both verification and the surgery transaction.
func (g *preparedHold) current(ls *liveSwarm, caller string, rec *TaskRecord, now time.Time) bool {
	return now.Before(g.expires) && !g.manager.closing.Load() && ls == g.swarm &&
		ls.active.Load() && ls.aggregate.Status() == SwarmStatusActive && ls.swarmID == g.request.SwarmID &&
		g.caller.Name == caller && g.caller.ConversationID == g.request.CallerConvID &&
		!ls.aggregate.EnrollmentReserved(caller) && g.caller.Matches(ls.aggregate.Member(caller)) &&
		rec.Name == g.request.TaskName && rec.Status != TaskStatusWaitingHold &&
		g.taskID != "" && rec.TaskID == g.taskID && rec.SpecRevision == g.specRevision &&
		g.version.Matches(rec) && rec.UpdatedAt.Equal(g.updatedAt)
}

func (g *HoldGrant) belongsTo(m *Manager) bool {
	return m != nil && !m.closing.Load() && g != nil && g.grant != nil && g.grant.manager == m
}

// CheckHold lets a caller revalidate before signing an action. It neither
// reserves the task nor spends the grant. CommitHold checks the target again.
func (m *Manager) CheckHold(g *HoldGrant) error {
	if !g.belongsTo(m) || g.grant.spent.Load() {
		return ErrHoldGrant
	}
	ls, caller, rec, err := m.lockHoldTarget(g.grant.request)
	if err != nil {
		return err
	}
	defer ls.mu.Unlock()
	if !g.grant.current(ls, caller, rec, time.Now()) || g.grant.spent.Load() {
		return ErrHoldGrant
	}
	return nil
}

// CommitHold spends the grant before dispatch. Failed or uncertain attempts
// need a new grant. The ordinary HoldTask path owns coordination and rollback.
func (m *Manager) CommitHold(g *HoldGrant) (*TaskRecord, error) {
	if !g.belongsTo(m) || !g.grant.spent.CompareAndSwap(false, true) {
		return nil, ErrHoldGrant
	}
	_, task, err := m.holdTaskWithPreview(g.grant.request, g.grant)
	return task, err
}
