package views

import (
	"strings"

	"github.com/WillBeebe/nectere/internal/swarm/model"
)

const MemberStateKilled = model.MemberStateKilled
const TaskStatusWaitingDeps = model.TaskStatusWaitingDeps
const TaskStatusWaitingGate = model.TaskStatusWaitingGate
const TaskStatusWaitingPaths = model.TaskStatusWaitingPaths
const TaskStatusWaitingHold = model.TaskStatusWaitingHold
const TaskStatusBlocked = model.TaskStatusBlocked
const TaskStatusUnclaimed = model.TaskStatusUnclaimed
const TaskStatusActive = model.TaskStatusActive
const TaskStatusReported = model.TaskStatusReported
const TaskStatusReviewed = model.TaskStatusReviewed
const TaskStatusAccepted = model.TaskStatusAccepted
const TaskStatusRejected = model.TaskStatusRejected
const TaskStatusIncomplete = model.TaskStatusIncomplete
const TaskStatusSkipped = model.TaskStatusSkipped
const TaskStatusCancelled = model.TaskStatusCancelled
const TaskStatusSuperseded = model.TaskStatusSuperseded
const TaskStatusBypassed = model.TaskStatusBypassed

type TaskRecord = model.TaskRecord
type EffectiveTaskStats = model.EffectiveTaskStats
type OrphanTaskHint = model.OrphanTaskHint
type SwarmSnapshot = model.SwarmSnapshot
type SwarmSummary = model.SwarmSummary

func nonEmpty(s, fallback string) string {
	if strings.TrimSpace(s) != "" {
		return s
	}
	return fallback
}
