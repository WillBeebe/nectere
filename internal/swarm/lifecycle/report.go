package lifecycle

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

// ReportArtifactCommand contains detached, validated slot contents. Slot
// admission remains with the aggregate owner while task reservations live there.
type ReportArtifactCommand struct {
	Content, MediaType string
	AdditionalSlots    map[string]string
	StagedArtifacts    map[string]nex.ArtifactRef
}

// ReportArtifacts separates all staged slots from the new artifacts to project
// onto the task. Streaming and child-rollup artifacts are supplied separately.
type ReportArtifacts struct {
	Primary             nex.ArtifactRef
	StagedArtifacts     map[string]nex.ArtifactRef
	AdditionalArtifacts map[string]nex.ArtifactRef
}

// ReportCommit captures the inputs selected under the task reservation. Scoped
// signing and artifact/protocol handles belong exclusively to the adapter.
type ReportCommit struct {
	MethodHash                                          string `json:",omitempty"`
	TaskName, ProtocolID, Scope, Slot, Purpose, Summary string
	Expected                                            TaskVersion
	Height                                              uint64
	Worker                                              nex.Public
	Outcome                                             nex.WorkOutcome
	Artifacts                                           ReportArtifacts
	AllowedSlots                                        []string
	PinnedDependencies                                  []nex.TaskDependency
	ExtraOutputs                                        []nex.NamedArtifact
	ExtraEvidence, ManifestClaims                       []string
	Attestation                                         *nex.ExecutionAttestation
	TokenTotal                                          uint64
}

type ReportReceipt struct {
	TaskName, ProtocolID, ProtocolHead string
	Generation, Height                 uint64
	StageID                            string
	Report                             nex.StageReport
	Outcome                            nex.WorkOutcome
	Manifest                           *nex.EvidenceManifest
	Attestation                        *nex.ExecutionAttestation
}

type ReportStreamingMetadata struct {
	CheckpointCount uint64
	RootDigest      string
}

// ReportTransition projects a committed report without retaining aggregate
// references. The facade still atomically updates members and reservations,
// emits board records, and persists that aggregate under its existing lock.
type ReportTransition struct {
	ReportModelStable                      bool `json:",omitempty"`
	Expected                               TaskVersion
	Height                                 uint64
	Receipt                                ReportReceipt
	Summary, Slot                          string
	PrimaryArtifact                        nex.ArtifactRef
	ExtraArtifacts                         map[string]nex.ArtifactRef
	ProtocolVersion                        int
	CausalStageID                          string
	Streaming                              *ReportStreamingMetadata
	SpeculativeGroup, SpeculativeAttemptID string
	SpeculativeWinner                      bool
	ChildSwarmIDs, ChildRollupDigests      []string
	Now                                    time.Time
}

type ReportResult struct{ Task *model.TaskRecord }

type ContributionTransition struct {
	TaskName string
	Expected TaskVersion
	Slot     string
	Artifact nex.ArtifactRef
	Now      time.Time
}

// ApplyContribution stages a secondary output without completing the attempt.
// The legacy operation reservation remains held through artifact I/O and install.
func ApplyContribution(current *model.TaskRecord, in ContributionTransition) (ReportResult, error) {
	if !in.Expected.Matches(current) {
		return ReportResult{}, fmt.Errorf("task %q state changed concurrently while staging slot %q", in.TaskName, in.Slot)
	}
	if current.Name != in.TaskName || !activeReportLease(current) || !slices.Contains(current.Outputs, in.Slot) {
		return ReportResult{}, fmt.Errorf("task %q is not eligible to stage contribution slot %q", in.TaskName, in.Slot)
	}
	if in.Now.IsZero() {
		return ReportResult{}, fmt.Errorf("contribution transition requires an explicit timestamp")
	}
	rec := model.CloneTask(current)
	if rec.Artifacts == nil {
		rec.Artifacts = make(map[string]nex.ArtifactRef)
	}
	rec.Artifacts[in.Slot] = in.Artifact
	rec.UpdatedAt = in.Now.UTC()
	return ReportResult{Task: rec}, nil
}

func ApplyReport(current *model.TaskRecord, in ReportTransition) (ReportResult, error) {
	if err := validateReport(current, in); err != nil {
		return ReportResult{}, err
	}
	return projectReport(model.CloneTask(current), in), nil
}

func validateReport(current *model.TaskRecord, in ReportTransition) error {
	if !in.Expected.Matches(current) {
		return fmt.Errorf("task %q state changed concurrently during work report", in.Receipt.TaskName)
	}
	if in.Now.IsZero() {
		return fmt.Errorf("report transition requires an explicit timestamp")
	}
	if current.Name != in.Receipt.TaskName || !activeReportLease(current) || in.Receipt.ProtocolID != current.ProtocolID || in.Receipt.Generation != current.Generation || in.Receipt.ProtocolHead == "" || in.Receipt.Height != in.Height {
		return fmt.Errorf("task %q report receipt does not match active protocol generation", current.Name)
	}
	// Only project output references present in the committed signed payload.
	// Streaming counts and child membership are separately verified by the
	// facade before this transition; their artifact identities are still bound.
	outputMatches := func(name string, ref nex.ArtifactRef) bool {
		return in.Receipt.Manifest != nil && slices.ContainsFunc(in.Receipt.Manifest.Outputs, func(output nex.NamedArtifact) bool {
			return output.Name == name && output.Ref == ref
		})
	}
	wantStage := strings.TrimSpace(in.Receipt.StageID)
	if wantStage == "" {
		wantStage = "work"
	}
	if in.Receipt.Outcome == "" || in.Receipt.Report.StageID != wantStage || in.Receipt.Report.ProtocolID != in.Receipt.ProtocolID || !outputMatches(in.Slot, in.PrimaryArtifact) {
		return fmt.Errorf("task %q report receipt does not match primary artifact", current.Name)
	}
	for name, ref := range in.ExtraArtifacts {
		if !outputMatches(name, ref) {
			return fmt.Errorf("task %q report receipt does not match extra artifact %q", current.Name, name)
		}
	}
	return nil
}

// projectReport runs only after complete validation, on either an owned record
// or the pure API's detached copy. All retained command fields are copied here.
func projectReport(rec *model.TaskRecord, in ReportTransition) ReportResult {
	now := in.Now.UTC()
	rec.AttemptHeight = in.Height + 1
	rec.ProtocolHead = in.Receipt.ProtocolHead
	rec.ReportHash = nex.Hash(in.Receipt.Report)
	rec.ReportOutcome = in.Receipt.Outcome
	rec.ReportModelStable = in.ReportModelStable
	rec.ReportSummary = in.Summary
	rec.ReportAttestation = nil
	if in.Receipt.Attestation != nil {
		att := *in.Receipt.Attestation
		rec.ReportAttestation = &att
	}
	rec.ReportedAt = &now
	if rec.Artifacts == nil {
		rec.Artifacts = make(map[string]nex.ArtifactRef)
	}
	rec.Artifacts[in.Slot] = in.PrimaryArtifact
	for name, ref := range in.ExtraArtifacts {
		rec.Artifacts[name] = ref
	}
	if in.ProtocolVersion > 0 {
		rec.ProtocolVersion = in.ProtocolVersion
	}
	if in.CausalStageID != "" {
		rec.CausalStageID = in.CausalStageID
	}
	if in.Streaming != nil {
		rec.StreamingChunks = int(in.Streaming.CheckpointCount)
		rec.StreamingRootDigest = in.Streaming.RootDigest
	}
	if group := strings.TrimSpace(in.SpeculativeGroup); group != "" {
		rec.SpeculativeGroup = group
	}
	if attempt := strings.TrimSpace(in.SpeculativeAttemptID); attempt != "" {
		rec.SpeculativeAttemptID = attempt
	}
	if in.SpeculativeWinner {
		rec.SpeculativeWinner = true
	}
	if len(in.ChildSwarmIDs) > 0 {
		rec.ChildSwarmIDs = slices.Clone(in.ChildSwarmIDs)
		rec.DelegatedChildSwarmID = ""
		rec.ChildRollupDigests = slices.Clone(in.ChildRollupDigests)
	}
	SetTaskStatus(rec, model.TaskStatusReported, now)
	rec.UpdatedAt = now
	return ReportResult{Task: rec}
}

func activeReportLease(task *model.TaskRecord) bool {
	return task.Status == model.TaskStatusActive && task.Generation > 0 && task.Lease != nil &&
		task.Lease.Generation == task.Generation && task.Lease.ProtocolID == task.ProtocolID
}
