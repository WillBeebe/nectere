package crossover

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"slices"
	"time"
)

// Only read the final output and routing fields. Never log a raw run, error
// string, hidden work, input prompt, or conversation identifier.
type runRecord struct {
	ID    string `json:"run_id"`
	Nodes map[string]struct {
		Label    string    `json:"model_label"`
		Enum     string    `json:"model_enum"`
		Status   string    `json:"status"`
		Output   string    `json:"output"`
		Started  time.Time `json:"started_at"`
		Finished time.Time `json:"finished_at"`
	} `json:"nodes"`
}

// Observe projects a completed dag-ctl status result into sensitive NDJSON.
// The caller supplies experimental strata. Do not infer matching evidence
// from the pipeline name, or mistake requested routing for resolved routing.
func Observe(in io.Reader, out io.Writer, lane, evidence, template string) error {
	if (lane != "live" && lane != "shadow") || !label(evidence) || !label(template) {
		return errors.New("observe requires a lane, evidence and template ID")
	}
	const maxBytes = 32 << 20
	b, err := io.ReadAll(io.LimitReader(in, maxBytes+1))
	if err != nil || len(b) > maxBytes {
		return errors.New("unreadable or oversized run")
	}
	var envelope struct {
		Run *runRecord `json:"run"`
		runRecord
	}
	if json.Unmarshal(b, &envelope) != nil {
		return errors.New("invalid run JSON")
	}
	r := &envelope.runRecord
	if envelope.Run != nil {
		r = envelope.Run
	}
	if !label(r.ID) || len(r.Nodes) == 0 {
		return errors.New("missing run ID or nodes")
	}
	var result bytes.Buffer
	for _, id := range slices.Sorted(maps.Keys(r.Nodes)) {
		n := r.Nodes[id]
		model := n.Label
		if model == "" {
			model = n.Enum
		}
		ms := n.Finished.Sub(n.Started).Milliseconds()
		a := Attempt{Run: r.ID, Subject: id, Model: model, Lane: lane, Template: template, Evidence: evidence, ElapsedMS: &ms}
		switch n.Status {
		case "completed":
			a.Status = "ok"
			a.Text = n.Output
		case "failed", "cancelled", "canceled":
			a.Status = "error"
		case "timed_out", "timeout":
			a.Status = "timeout"
		case "skipped":
			a.Status = "skipped"
			ms = 0
		default:
			return errors.New("run has unfinished or unknown node status")
		}
		if a.Status != "skipped" && (n.Finished.IsZero() || n.Started.IsZero() || n.Finished.Before(n.Started)) {
			return errors.New("missing or inconsistent node timestamps")
		}
		line, err := json.Marshal(a)
		if _, ok := parse(line); err != nil || !ok || len(line) >= 1<<20 {
			return errors.New("invalid observation or missing resolved model")
		}
		result.Write(line)
		result.WriteByte('\n')
	}
	if result.Len() > maxBytes || len(r.Nodes) > 20000 {
		return errors.New("observation batch exceeds report limits")
	}
	_, err = result.WriteTo(out)
	return err
}
