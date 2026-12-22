package lifecycle

import (
	"fmt"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

type WitnessSwapStage string

const (
	WitnessSwapPriorClosed    WitnessSwapStage = "prior_closed"
	WitnessSwapLeaseCommitted WitnessSwapStage = "lease_committed"
	WitnessSwapReported       WitnessSwapStage = "reported"
)

// WitnessSwapTransition projects one proven progress boundary of a healer's
// multi-store operation. Neither partial failure nor success may replace a
// task that moved past the originally reserved generation and head.
type WitnessSwapTransition struct {
	Expected                                        TaskVersion
	TaskID                                          string
	Stage                                           WitnessSwapStage
	Lease                                           *nex.TaskLease
	ProtocolHead, DissentPolicy, ReportHash, Reason string
	Witnesses                                       []string
	AttemptHeight, WorkByHeight, ReturnByHeight     uint64
	Now                                             time.Time
}

func ApplyWitnessSwap(current *model.TaskRecord, in WitnessSwapTransition) (*model.TaskRecord, error) {
	if !in.Expected.Matches(current) || current.TaskID != in.TaskID {
		return nil, fmt.Errorf("task state changed concurrently during swap_stalled_witness")
	}
	if in.Now.IsZero() || in.ProtocolHead == "" {
		return nil, fmt.Errorf("witness swap requires committed head and timestamp")
	}
	next := model.CloneTask(current)
	switch in.Stage {
	case WitnessSwapPriorClosed:
		next.ProtocolHead, next.Outcome, next.ResolutionOutcome = in.ProtocolHead, nex.TaskIncomplete, "incomplete"
		next.ResolutionReason = in.Reason
		SetTaskStatus(next, model.TaskStatusIncomplete, in.Now)
	case WitnessSwapLeaseCommitted, WitnessSwapReported:
		if in.Lease == nil || in.Lease.Generation != current.Generation+1 || in.Lease.TaskID != current.TaskID || in.Lease.ProtocolID == "" {
			return nil, fmt.Errorf("witness swap lease does not bind successor generation")
		}
		next.DissentPolicy = in.DissentPolicy
		next.RequiredWitnesses = slices.Clone(in.Witnesses)
		next.Generation = in.Lease.Generation
		next.ProtocolID = in.Lease.ProtocolID
		next.ProtocolHead = in.ProtocolHead
		next.Lease = model.CloneNexTaskLease(in.Lease)
		next.AttemptHeight, next.WorkByHeight, next.ReturnByHeight = in.AttemptHeight, in.WorkByHeight, in.ReturnByHeight
		next.Reviews = nil
		next.ChallengeCount = 0
		if in.Stage == WitnessSwapReported {
			if in.ReportHash == "" {
				return nil, fmt.Errorf("witness swap reported stage requires report hash")
			}
			next.ReportHash = in.ReportHash
			reported := in.Now
			next.ReportedAt = &reported
			next.ResolutionOutcome, next.ResolutionReason = "", ""
			SetTaskStatus(next, model.TaskStatusReported, in.Now)
		} else {
			SetTaskStatus(next, model.TaskStatusActive, in.Now)
		}
	default:
		return nil, fmt.Errorf("unknown witness swap progress stage %q", in.Stage)
	}
	next.UpdatedAt = in.Now
	return next, nil
}

func TouchTask(current *model.TaskRecord, expected TaskVersion, now time.Time) (*model.TaskRecord, error) {
	if !expected.Matches(current) || now.IsZero() {
		return nil, fmt.Errorf("task changed before activity projection")
	}
	next := model.CloneTask(current)
	next.UpdatedAt = now
	return next, nil
}
