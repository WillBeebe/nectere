package progress

import (
	"fmt"
	"slices"
	"strings"
	"unicode"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Outcome is a read projection, never a settlement, receipt or authorization.
// ViewRevision is the board cursor. ViewToken also changes for facts (e.g.
// a new receipt) that need not advance the board.
type Outcome struct {
	Version        int                `json:"version"`
	ViewRevision   uint64             `json:"view_revision"`
	ViewToken      string             `json:"view_token"`
	Goal           string             `json:"goal"`
	Work           string             `json:"work"`
	Acceptance     string             `json:"acceptance"`
	Verification   string             `json:"verification"`
	Summary        string             `json:"summary"`
	Subject        *OutcomeSubject    `json:"subject,omitempty"`
	Evidence       []OutcomeEvidence  `json:"evidence"`
	Deliveries     []OutcomeDelivery  `json:"deliveries"`
	Delivery       string             `json:"delivery,omitempty"`
	Attention      []OutcomeAttention `json:"attention"`
	AttentionCount int                `json:"attention_count"`
	Actions        []string           `json:"actions"`
	Text           string             `json:"text"`
}

type OutcomeSubject struct {
	Task        string `json:"task"`
	Generation  uint64 `json:"generation"`
	TaskID      string `json:"task_id,omitempty"`
	Description string `json:"description,omitempty"`
	Disposition string `json:"disposition,omitempty"`
	ReportRef   string `json:"report_ref,omitempty"`
	ResultRef   string `json:"result_ref,omitempty"`
}

type OutcomeEvidence struct {
	TreeRef    string `json:"tree_ref,omitempty"`
	CommandRef string `json:"command_ref,omitempty"`
	OutputRef  string `json:"output_ref,omitempty"`
	ExitCode   *int   `json:"exit_code,omitempty"`
	Kind       string `json:"kind"`
	Scope      string `json:"scope"`
	State      string `json:"state"`
	Ref        string `json:"ref,omitempty"`
}

type OutcomeDelivery struct {
	Namespace        string `json:"namespace,omitempty"`
	TargetRef        string `json:"target_ref,omitempty"`
	ExpectedInputRef string `json:"expected_input_ref,omitempty"`
	Target           string `json:"target"`
	AttemptRef       string `json:"attempt_ref,omitempty"`
	// A past attempt does not establish whether this destination was required.
	Required   *bool  `json:"required,omitempty"`
	State      string `json:"state"`
	Ref        string `json:"ref,omitempty"`
	ObservedAt string `json:"observed_at,omitempty"`
	InputRef   string `json:"input_ref,omitempty"`
}

type OutcomeAttention struct {
	ID       string `json:"id"`
	Revision string `json:"revision,omitempty"`
	Kind     string `json:"kind"`
	Summary  string `json:"summary"`
	Task     string `json:"task,omitempty"`
	GateID   string `json:"gate_id,omitempty"`
}

// OutcomeInputs brings the existing pure policy predicates across the
// lifecycle -> progress dependency and carries only authorized, detached
// delivery metadata. It never retains a manager, client or store.
type OutcomeInputs struct {
	AssignmentGap       func(*model.TaskRecord) string
	Escalatable         func(string) bool
	DependenciesCurrent func(*model.SwarmSnapshot, *model.TaskRecord) bool
	Deliveries          []OutcomeDelivery
}

const maxOutcomeRows = 8

// excerpt keeps claims visibly attributable and single-line in both terminals
// and cards. Bound work as well as output for unexpectedly long source text.
func excerpt(value string, limit int) string {
	var b strings.Builder
	n := 0
	for i, r := range value {
		if n >= limit || i > limit*8 {
			b.WriteRune('…')
			break
		}
		if unicode.IsSpace(r) {
			r = ' '
		} else if !unicode.IsPrint(r) {
			continue
		}
		b.WriteRune(r)
		n++
	}
	return strings.Join(strings.Fields(b.String()), " ")
}

// BuildOutcome evaluates only the supplied snapshot and its matching stats.
// No calls into the executor, proof store or workspace happen while rendering.
func BuildOutcome(s *model.SwarmSnapshot, stats model.EffectiveTaskStats, in OutcomeInputs) Outcome {
	o := Outcome{
		Version: 1, Work: "unknown", Acceptance: "unknown", Verification: "unknown",
		Summary: "No snapshot available.", Evidence: []OutcomeEvidence{}, Deliveries: []OutcomeDelivery{},
		Attention: []OutcomeAttention{}, Actions: []string{},
	}
	if s == nil {
		o.Text = o.Summary
		return o
	}
	o.ViewRevision = s.BoardSeq
	o.Goal = excerpt(nonEmpty(s.GoalPurpose, s.Title), 240)
	submitting := false
	for _, ev := range s.Attention {
		if !ev.Pending || in.Escalatable == nil || !in.Escalatable(ev.Kind) {
			continue
		}
		if ev.DecisionState != "" {
			submitting = submitting || ev.DecisionState == "submitting"
			continue
		}
		o.AttentionCount++
		if len(o.Attention) < maxOutcomeRows {
			o.Attention = append(o.Attention, OutcomeAttention{
				ID: ev.ID, Revision: ev.Revision, Kind: excerpt(ev.Kind, 64),
				Summary: excerpt(nonEmpty(ev.Summary, ev.Kind), 240),
				Task:    excerpt(ev.TaskName, 128), GateID: excerpt(ev.GateID, 128),
			})
		}
	}
	if len(o.Attention) > 0 {
		o.Actions = append(o.Actions, "inspect_attention")
	}
	o.projectDeliveries(s.DeliveryTargets, in.Deliveries)
	result := inspectWork(s, stats, in)
	o.Work, o.Acceptance, o.Verification = result.work, result.acceptance, result.verification
	if t := result.focus; t != nil {
		o.describeTask(t, result.focusEvidence)
	}
	o.Summary = o.headline(result, stats)
	if submitting && o.AttentionCount == 0 {
		o.Summary = "Waiting for confirmation of the submitted decision."
	}
	o.Text = o.plainText()
	// No wall clock or map iteration order participates in the token.
	o.ViewToken = nex.Hash(struct {
		Swarm, Plan, Policy string
		Epoch               uint64
		View                Outcome
	}{s.SwarmID, s.NexumPlanHead, s.PermissionPolicy, s.SteeringEpoch, o})
	return o
}

func (o *Outcome) describeTask(t *model.TaskRecord, review reportState) {
	name := excerpt(t.Name, 128)
	o.Subject = &OutcomeSubject{Task: name, Generation: t.Generation, TaskID: excerpt(t.TaskID, 128),
		Description: excerpt(t.Purpose, 240), Disposition: excerpt(t.Status, 64)}
	o.Actions = append(o.Actions, "inspect_task")
	if review.stale {
		o.Evidence = append(o.Evidence, OutcomeEvidence{Kind: "report", Scope: name, State: "stale"})
		return
	}
	o.Subject.ReportRef = excerpt(t.ReportHash, 128)
	if t.Result != nil && t.Result.Lease.Generation == t.Generation && t.Result.Lease.ProtocolID == t.ProtocolID && t.Result.Lease.TaskID == t.TaskID {
		o.Subject.ResultRef = excerpt(t.ResultHash, 128)
	}
	if t.ReportHash != "" {
		state := "reported"
		if review.failed {
			state = "failed"
		}
		o.Evidence = append(o.Evidence, OutcomeEvidence{Kind: "report", Scope: name, State: state, Ref: o.Subject.ReportRef})
	}
	if len(t.Reviews) > 0 || len(t.RequiredWitnesses) > 0 {
		state := "pending"
		switch {
		case review.dissent:
			state = "dissent"
		case review.reviewed:
			state = "reviewed"
		}
		o.Evidence = append(o.Evidence, OutcomeEvidence{Kind: "review", Scope: name, State: state})
		o.Actions = append(o.Actions, "inspect_review")
	}
	// An artifact digest proves neither execution nor freshness. Do not read
	// untrusted receipt bytes, infer a diff from owned_paths, or call this a pass.
	for _, slot := range []string{"execution_receipt", "patch", "diff", "output"} {
		if ref, ok := t.Artifacts[slot]; ok && ref.Digest != "" && t.ReportHash != "" {
			o.Evidence = append(o.Evidence, OutcomeEvidence{Kind: slot, Scope: name, State: "reported", Ref: excerpt(ref.Digest, 128)})
		}
	}
	if len(o.Evidence) > 0 {
		o.Actions = append(o.Actions, "inspect_evidence")
	}
}

func (o Outcome) headline(r workState, stats model.EffectiveTaskStats) string {
	switch {
	case len(o.Attention) > 0:
		return fmt.Sprintf("Needs attention · %s", o.Attention[0].Summary)
	case o.Work == "cancelled":
		return "Work was cancelled."
	case r.problem != "":
		return r.problem
	}
	for _, d := range o.Deliveries {
		if d.State == "stale" && d.Required != nil && *d.Required {
			return fmt.Sprintf("The latest %s attempt used a different input.", d.Target)
		}
		if d.State == "unknown" && d.AttemptRef == "" {
			continue
		}
		if d.State == "unknown" || d.State == "failed" || d.State == "quarantined" {
			return fmt.Sprintf("Check the %s attempt before retrying. Its state is %s.", d.Target, d.State)
		}
	}
	switch {
	case o.Work == "paused":
		return "Work is paused."
	case o.Work == "empty" && stats.Skipped > 0:
		return fmt.Sprintf("All %d tasks were excluded from active work.", stats.Skipped)
	case o.Work == "empty":
		return "No tasks have been recorded."
	case o.Work == "incomplete":
		return fmt.Sprintf("Stopped with %d of %d tasks accepted.", stats.Accepted, stats.EffectiveTotal)
	case o.Acceptance == "accepted_with_dissent":
		return "Work was accepted with recorded dissent."
	case o.Work == "completed" && o.Delivery != "" && o.Delivery != "observed" && o.Delivery != "optional":
		return "Work was accepted. Required delivery is still unconfirmed."
	case o.Subject != nil:
		if t := r.focus; t.ReportSummary != "" && !r.focusEvidence.stale && t.ReportHash != "" {
			return fmt.Sprintf("Reported by %s · %s", o.Subject.Task, excerpt(t.ReportSummary, 240))
		}
		return fmt.Sprintf("%s · %s", o.Subject.Task, nonEmpty(o.Subject.Description, o.Subject.Disposition))
	default:
		return "No current result is available."
	}
}

// These additional checks attest to a specific handoff, never to the
// state of a mutable checkout at the time someone reads the status.
func (o Outcome) WithVerifiedEvidence(rows []OutcomeEvidence) Outcome {
	o.Evidence = append(slices.Clone(o.Evidence), rows...)
	for _, row := range rows {
		if row.Kind == "execution" && row.ExitCode != nil && *row.ExitCode != 0 {
			o.Verification = "failed"
			if o.AttentionCount == 0 {
				o.Summary = fmt.Sprintf("The recorded command exited %d.", *row.ExitCode)
			}
		}
	}
	o.Text = o.plainText()
	o.ViewToken = nex.Hash(o)
	return o
}

func (o Outcome) WithInvalidHandoff(failed bool) Outcome {
	o.Verification, o.Acceptance = "stale", "unknown"
	reason := "The report or review differs from the signed handoff."
	if failed {
		o.Verification = "failed"
		reason = "The latest handoff or artifact check failed."
	}
	if o.Work == "completed" {
		o.Work = "incomplete"
	}
	if o.AttentionCount == 0 {
		o.Summary = reason
	}
	o.Evidence = []OutcomeEvidence{{Kind: "task_handoff", State: o.Verification, Scope: o.Subject.Task}}
	o.Text = o.plainText()
	o.ViewToken = nex.Hash(o)
	return o
}

func (o Outcome) plainText() string {
	var b strings.Builder
	b.WriteString(o.Summary)
	if o.AttentionCount > 1 {
		fmt.Fprintf(&b, " (+%d more)", o.AttentionCount-1)
	}
	if o.Goal != "" {
		fmt.Fprintf(&b, "\nGoal · %s", o.Goal)
	}
	fmt.Fprintf(&b, "\nWork %s · acceptance %s · evidence %s", o.Work, strings.ReplaceAll(o.Acceptance, "_", " "), o.Verification)
	if o.Subject != nil {
		fmt.Fprintf(&b, "\n%s · generation %d · %s", o.Subject.Task, o.Subject.Generation, o.Subject.Disposition)
		if o.Subject.ReportRef != "" {
			fmt.Fprintf(&b, " · report %.12s", o.Subject.ReportRef)
		}
	}
	receipt, execution := false, false
	for _, e := range o.Evidence {
		switch e.Kind {
		case "task_handoff":
			if e.State == "verified" {
				fmt.Fprintf(&b, "\nSigned handoff verified · %.12s", e.Ref)
			}
		case "artifact_digest":
			fmt.Fprintf(&b, "\n%s artifact digest verified · %.12s", e.Scope, e.Ref)
		case "execution_receipt":
			receipt = true
		case "execution":
			if e.ExitCode != nil {
				execution = true
				fmt.Fprintf(&b, "\nRecorded command %.12s exited %d on input %.12s. Checkout freshness unknown.", e.CommandRef, *e.ExitCode, e.TreeRef)
			}
		}
	}
	if receipt && !execution {
		b.WriteString("\nExecution receipt reported. Current test status is unknown.")
	}
	for _, d := range o.Deliveries {
		fmt.Fprintf(&b, "\n%s · %s", d.Target, d.State)
		if d.Required != nil {
			if *d.Required {
				b.WriteString(" · required")
			} else {
				b.WriteString(" · optional")
			}
		}
		if d.Ref != "" {
			fmt.Fprintf(&b, " · receipt %.12s", d.Ref)
		}
	}
	return b.String()
}
