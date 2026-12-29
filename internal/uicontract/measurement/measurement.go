// Package measurement computes offline timing, rework, overlap, interruption,
// and cost summaries from bounded Nectere history event logs without live DB
// access or external tooling.
package measurement

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/uicontract/measurement/internal/measuref5"
)

const (
	// MaxInputBytes caps history JSON payloads to prevent unbounded reads.
	MaxInputBytes = 8 << 20 // 8 MiB
	// MaxEntries caps the number of history events processed in one run.
	MaxEntries = 50000

	maxActionBytes  = 64
	maxVerdictBytes = 256
)

// HistoryLog is the bounded JSON input format for offline measurement.
type HistoryLog struct {
	HeadSeq int64          `json:"head_seq"`
	Entries []HistoryEntry `json:"entries"`
	Cost    *CostInput     `json:"cost,omitempty"`
}

// HistoryEntry is one event record in a history log.
type HistoryEntry struct {
	Seq          int64    `json:"seq"`
	TaskName     *string  `json:"task_name"`
	Action       string   `json:"action"`
	Author       string   `json:"author"`
	TS           string   `json:"ts"`
	Verdict      *string  `json:"verdict"`
	USD          *float64 `json:"usd,omitempty"`
	CostUSD      *float64 `json:"cost_usd,omitempty"`
	InputTokens  *int64   `json:"input_tokens,omitempty"`
	OutputTokens *int64   `json:"output_tokens,omitempty"`
	ModelCalls   *int64   `json:"model_calls,omitempty"`
}

// CostInput carries optional top-level cost/token totals when supplied.
type CostInput struct {
	USD          *float64 `json:"usd,omitempty"`
	CostUSD      *float64 `json:"cost_usd,omitempty"`
	InputTokens  *int64   `json:"input_tokens,omitempty"`
	OutputTokens *int64   `json:"output_tokens,omitempty"`
	ModelCalls   *int64   `json:"model_calls,omitempty"`
	Partial      bool     `json:"partial,omitempty"`
}

// Summary contains all derived timing, rework, interruption, and cost metrics.
type Summary struct {
	HeadSeq                  int64                           `json:"head_seq"`
	EntryCount               int                             `json:"entry_count"`
	LaunchTS                 string                          `json:"launch_ts,omitempty"`
	AcceptanceStatus         string                          `json:"acceptance_status"`
	AcceptanceTS             string                          `json:"acceptance_ts,omitempty"`
	CalibrationMetric        string                          `json:"calibration_metric"`
	LaunchToAcceptanceSec    *float64                        `json:"launch_to_acceptance_sec"`
	SpanStartTS              string                          `json:"span_start_ts,omitempty"`
	SpanEndTS                string                          `json:"span_end_ts,omitempty"`
	SpanWallSec              float64                         `json:"span_wall_sec"`
	UnionWallSec             float64                         `json:"union_wall_sec"`
	WorkWindowSec            float64                         `json:"work_window_sec"`
	WorkWorkerSec            float64                         `json:"work_worker_sec"`
	ReviewWindowSec          float64                         `json:"review_window_sec"`
	ReviewWitnessSec         float64                         `json:"review_witness_sec"`
	RetriedWorkSec           float64                         `json:"retried_work_sec"`
	RetryCount               int                             `json:"retry_count"`
	OverlapSec               float64                         `json:"overlap_sec"`
	UncoveredGapSec          float64                         `json:"uncovered_gap_sec"`
	OperationalInterruptions OperationalInterruptionsSummary `json:"operational_interruptions"`
	SkippedOrSupersededTasks []string                        `json:"skipped_or_superseded_tasks"`
	Cost                     CostSummary                     `json:"cost"`
	Tasks                    []TaskSummary                   `json:"tasks"`
	Notes                    []string                        `json:"notes,omitempty"`
}

// OperationalInterruptionsSummary groups non-defect operational interruptions
// (e.g. MCP detach, member kill/respawn, incomplete predecessor handoff).
type OperationalInterruptionsSummary struct {
	Count            int                       `json:"count"`
	TotalDurationSec float64                   `json:"total_duration_sec"`
	Items            []OperationalInterruption `json:"items"`
}

// OperationalInterruption represents one non-defect operational disruption.
type OperationalInterruption struct {
	Seq         int64   `json:"seq"`
	TaskName    string  `json:"task_name,omitempty"`
	Kind        string  `json:"kind"`
	Author      string  `json:"author,omitempty"`
	StartTS     string  `json:"start_ts"`
	EndTS       string  `json:"end_ts,omitempty"`
	DurationSec float64 `json:"duration_sec"`
	IsDefect    bool    `json:"is_defect"`
	Note        string  `json:"note,omitempty"`
}

// CostSummary reports observed cost metadata without fabricating zeros for
// absent telemetry.
type CostSummary struct {
	Status       string   `json:"status"`
	USD          *float64 `json:"usd"`
	InputTokens  *int64   `json:"input_tokens"`
	OutputTokens *int64   `json:"output_tokens"`
	ModelCalls   *int64   `json:"model_calls"`
}

// TaskSummary reports per-task execution, review, retry, and interruption metrics.
type TaskSummary struct {
	TaskName         string  `json:"task_name"`
	Status           string  `json:"status"`
	Attempts         int     `json:"attempts"`
	Retries          int     `json:"retries"`
	Rejections       int     `json:"rejections"`
	WorkWindowSec    float64 `json:"work_window_sec"`
	WorkWorkerSec    float64 `json:"work_worker_sec"`
	ReviewWindowSec  float64 `json:"review_window_sec"`
	ReviewWitnessSec float64 `json:"review_witness_sec"`
	RetriedWorkSec   float64 `json:"retried_work_sec"`
	Interruptions    int     `json:"interruptions"`
}

type interval struct {
	start time.Time
	end   time.Time
}

type parsedEntry struct {
	entry HistoryEntry
	ts    time.Time
}

type taskState struct {
	name             string
	status           string
	attempts         int
	retries          int
	rejections       int
	inWork           bool
	paused           bool
	currentIsRetry   bool
	workStart        time.Time
	inReview         bool
	reviewStart      time.Time
	reviewWitnessEnd map[string]time.Time
	workIntervals    []interval
	reviewIntervals  []interval
	witnessIntervals []interval
	retriedWorkSec   float64
	interruptions    int
	firstSeq         int64
}

type openInterruption struct {
	seq      int64
	taskName string
	kind     string
	author   string
	start    time.Time
	note     string
}

// SummarizeFile reads a bounded JSON history file (<= MaxInputBytes) and returns
// its measurement Summary.
func SummarizeFile(path string) (Summary, error) {
	f, err := os.Open(path)
	if err != nil {
		return Summary{}, err
	}
	defer f.Close()

	limited := io.LimitReader(f, MaxInputBytes+1)
	data, err := io.ReadAll(limited)
	if err != nil {
		return Summary{}, err
	}
	if len(data) > MaxInputBytes {
		return Summary{}, fmt.Errorf("input exceeds max size of %d bytes", MaxInputBytes)
	}
	return SummarizeJSON(data)
}

// SummarizeJSON parses a bounded JSON history payload and computes Summary.
func SummarizeJSON(data []byte) (Summary, error) {
	if len(data) > MaxInputBytes {
		return Summary{}, fmt.Errorf("input exceeds max size of %d bytes", MaxInputBytes)
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return Summary{}, errors.New("empty history JSON payload")
	}

	var log HistoryLog
	dec := json.NewDecoder(bytes.NewReader(data))
	if err := dec.Decode(&log); err != nil {
		return Summary{}, fmt.Errorf("decode history JSON: %w", err)
	}
	if err := ensureEOF(dec); err != nil {
		return Summary{}, fmt.Errorf("trailing data in history JSON: %w", err)
	}
	return summarizeLog(log)
}

func ensureEOF(dec *json.Decoder) error {
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return errors.New("unexpected extra JSON value")
		}
		return err
	}
	return nil
}

func summarizeLog(log HistoryLog) (Summary, error) {
	if log.HeadSeq < 0 {
		return Summary{}, fmt.Errorf("head_seq must be >= 0, got %d", log.HeadSeq)
	}
	if len(log.Entries) > MaxEntries {
		return Summary{}, fmt.Errorf("entry count %d exceeds max %d", len(log.Entries), MaxEntries)
	}
	if len(log.Entries) == 0 {
		return Summary{}, errors.New("history log has no entries")
	}

	seenSeq := make(map[int64]struct{}, len(log.Entries))
	parsed := make([]parsedEntry, 0, len(log.Entries))
	for i, e := range log.Entries {
		if e.Seq <= 0 {
			return Summary{}, fmt.Errorf("entry %d has invalid seq %d (must be > 0)", i, e.Seq)
		}
		if log.HeadSeq > 0 && e.Seq > log.HeadSeq {
			return Summary{}, fmt.Errorf("entry seq %d exceeds head_seq %d", e.Seq, log.HeadSeq)
		}
		if _, dup := seenSeq[e.Seq]; dup {
			return Summary{}, fmt.Errorf("duplicate seq %d", e.Seq)
		}
		seenSeq[e.Seq] = struct{}{}

		ts, err := time.Parse(time.RFC3339Nano, e.TS)
		if err != nil {
			return Summary{}, fmt.Errorf("entry seq %d invalid timestamp %q: %w", e.Seq, e.TS, err)
		}
		if err := validateOptionalCost(e.Seq, e.USD, e.CostUSD, e.InputTokens, e.OutputTokens, e.ModelCalls); err != nil {
			return Summary{}, err
		}
		parsed = append(parsed, parsedEntry{entry: e, ts: ts})
	}
	if log.Cost != nil {
		if err := validateOptionalCost(0, log.Cost.USD, log.Cost.CostUSD, log.Cost.InputTokens, log.Cost.OutputTokens, log.Cost.ModelCalls); err != nil {
			return Summary{}, err
		}
	}

	sort.Slice(parsed, func(i, j int) bool {
		return parsed[i].entry.Seq < parsed[j].entry.Seq
	})

	minTS, maxTS := parsed[0].ts, parsed[0].ts
	for _, pe := range parsed[1:] {
		if pe.ts.Before(minTS) {
			minTS = pe.ts
		}
		if pe.ts.After(maxTS) {
			maxTS = pe.ts
		}
	}

	tasks := make(map[string]*taskState)
	getTask := func(name string, seq int64) *taskState {
		if st, ok := tasks[name]; ok {
			return st
		}
		st := &taskState{
			name:             name,
			status:           "observed",
			firstSeq:         seq,
			reviewWitnessEnd: make(map[string]time.Time),
		}
		tasks[name] = st
		return st
	}

	var (
		hasLaunchTS      bool
		launchTS         time.Time
		hasAcceptTS      bool
		lastAcceptTS     time.Time
		openDetaches     = make(map[string]*openInterruption)
		openKills        []*openInterruption
		interruptItems   = make([]OperationalInterruption, 0)
		interruptIntvs   []interval
		skippedSet       = make(map[string]struct{})
		allWorkIntervals []interval
		allRevIntervals  []interval
		allWitIntervals  []interval
		totalRetries     int
		totalRetriedSec  float64
		billableEnt      int64
		sumUSD           float64
		usdEntCount      int64
		sumInTok         int64
		inTokEntCount    int64
		sumOutTok        int64
		outTokEntCount   int64
		sumCalls         int64
		callsEntCount    int64
	)

	recordInterruption := func(it openInterruption, end time.Time, note string) {
		if end.Before(it.start) {
			end = it.start
		}
		dur := end.Sub(it.start).Seconds()
		finalNote := it.note
		if note != "" {
			if finalNote != "" {
				finalNote += "; " + note
			} else {
				finalNote = note
			}
		}
		interruptItems = append(interruptItems, OperationalInterruption{
			Seq:         it.seq,
			TaskName:    it.taskName,
			Kind:        it.kind,
			Author:      it.author,
			StartTS:     it.start.UTC().Format(time.RFC3339Nano),
			EndTS:       end.UTC().Format(time.RFC3339Nano),
			DurationSec: roundSec(dur),
			IsDefect:    false,
			Note:        finalNote,
		})
		if dur > 0 {
			interruptIntvs = append(interruptIntvs, interval{start: it.start, end: end})
		}
		if it.taskName != "" {
			getTask(it.taskName, it.seq).interruptions++
		}
	}

	closeWork := func(st *taskState, end time.Time) {
		if !st.inWork {
			return
		}
		if end.Before(st.workStart) {
			end = st.workStart
		}
		iv := interval{start: st.workStart, end: end}
		st.workIntervals = append(st.workIntervals, iv)
		allWorkIntervals = append(allWorkIntervals, iv)
		if st.currentIsRetry {
			dur := end.Sub(st.workStart).Seconds()
			st.retriedWorkSec += dur
			totalRetriedSec += dur
		}
		st.inWork = false
	}

	closeReview := func(st *taskState, end time.Time) {
		if !st.inReview {
			return
		}
		if end.Before(st.reviewStart) {
			end = st.reviewStart
		}
		iv := interval{start: st.reviewStart, end: end}
		st.reviewIntervals = append(st.reviewIntervals, iv)
		allRevIntervals = append(allRevIntervals, iv)
		if len(st.reviewWitnessEnd) > 0 {
			for _, wEnd := range st.reviewWitnessEnd {
				if wEnd.Before(st.reviewStart) {
					wEnd = st.reviewStart
				}
				wiv := interval{start: st.reviewStart, end: wEnd}
				st.witnessIntervals = append(st.witnessIntervals, wiv)
				allWitIntervals = append(allWitIntervals, wiv)
			}
		} else {
			st.witnessIntervals = append(st.witnessIntervals, iv)
			allWitIntervals = append(allWitIntervals, iv)
		}
		st.inReview = false
		st.reviewWitnessEnd = make(map[string]time.Time)
	}

	for _, pe := range parsed {
		e := pe.entry
		ts := pe.ts
		taskName := ""
		if e.TaskName != nil {
			taskName = *e.TaskName
		}
		verdict := ""
		if e.Verdict != nil {
			verdict = *e.Verdict
		}

		actionSafe := clampUTF8(e.Action, maxActionBytes)
		verdictUpperSafe := clampUTF8(extractLeadingVerdict(verdict), maxVerdictBytes)
		cls := measuref5.ClassifyEvent(actionSafe, verdictUpperSafe)

		if cls.Category == "work_end" || e.Action == "witness_reviewed" {
			billableEnt++
		}
		if u, ok := coalesceFloat(e.USD, e.CostUSD); ok {
			usdEntCount++
			sumUSD += u
			if math.IsInf(sumUSD, 0) || math.IsNaN(sumUSD) {
				return Summary{}, fmt.Errorf("seq %d USD sum overflow", e.Seq)
			}
		}
		if e.InputTokens != nil {
			var err error
			sumInTok, err = checkedAddInt64(sumInTok, *e.InputTokens)
			if err != nil {
				return Summary{}, fmt.Errorf("seq %d input_tokens %w", e.Seq, err)
			}
			inTokEntCount++
		}
		if e.OutputTokens != nil {
			var err error
			sumOutTok, err = checkedAddInt64(sumOutTok, *e.OutputTokens)
			if err != nil {
				return Summary{}, fmt.Errorf("seq %d output_tokens %w", e.Seq, err)
			}
			outTokEntCount++
		}
		if e.ModelCalls != nil {
			var err error
			sumCalls, err = checkedAddInt64(sumCalls, *e.ModelCalls)
			if err != nil {
				return Summary{}, fmt.Errorf("seq %d model_calls %w", e.Seq, err)
			}
			callsEntCount++
		}

		// Close pending member_killed recovery windows on member_spawned.
		if e.Action == "member_spawned" && len(openKills) > 0 {
			for _, k := range openKills {
				recordInterruption(*k, ts, "member_respawned")
			}
			openKills = nil
		}

		switch cls.Category {
		case "launch":
			if !hasLaunchTS {
				hasLaunchTS = true
				launchTS = ts
			}

		case "hold":
			if taskName != "" {
				st := getTask(taskName, e.Seq)
				if st.inWork {
					closeWork(st, ts)
					st.paused = true
				} else if st.status == "observed" {
					st.status = "held"
				}
			}

		case "work_start":
			if taskName == "" {
				continue
			}
			st := getTask(taskName, e.Seq)
			if e.Action == "task_resumed" {
				if st.paused && !st.inWork {
					st.inWork = true
					st.paused = false
					st.workStart = ts
				} else if st.status == "held" {
					st.status = "resumed"
				}
				continue
			}
			// task_claimed
			if st.inWork {
				closeWork(st, ts)
			}
			st.paused = false
			st.inWork = true
			st.workStart = ts
			st.attempts++
			st.currentIsRetry = measuref5.IsRetryClaim(int64(st.rejections))
			if st.currentIsRetry {
				st.retries++
				totalRetries++
			}
			st.status = "in_progress"

		case "work_end":
			if taskName == "" {
				continue
			}
			st := getTask(taskName, e.Seq)
			closeWork(st, ts)
			st.paused = false
			st.inReview = true
			st.reviewStart = ts
			st.reviewWitnessEnd = make(map[string]time.Time)
			st.status = "in_review"

		case "review":
			if taskName == "" || e.Action != "witness_reviewed" {
				continue
			}
			st := getTask(taskName, e.Seq)
			if st.inReview {
				prev, ok := st.reviewWitnessEnd[e.Author]
				if !ok || ts.After(prev) {
					st.reviewWitnessEnd[e.Author] = ts
				}
			}

		case "interruption":
			if e.Action == "member_mcp_detached" {
				it := &openInterruption{
					seq:      e.Seq,
					taskName: taskName,
					kind:     "mcp_detached",
					author:   e.Author,
					start:    ts,
					note:     "operational MCP detach (not a defect)",
				}
				openDetaches[taskName] = it
			} else if e.Action == "member_killed" {
				openKills = append(openKills, &openInterruption{
					seq:      e.Seq,
					taskName: taskName,
					kind:     "member_killed",
					author:   e.Author,
					start:    ts,
					note:     "operational member termination (not a defect)",
				})
			}

		case "skip":
			if taskName != "" {
				st := getTask(taskName, e.Seq)
				st.status = "skipped"
				skippedSet[taskName] = struct{}{}
			}

		case "finalized":
			if taskName == "" {
				continue
			}
			st := getTask(taskName, e.Seq)
			closeWork(st, ts)
			closeReview(st, ts)
			st.paused = false
			switch cls.VerdictKind {
			case "accepted":
				st.status = "accepted"
				if !hasAcceptTS || ts.After(lastAcceptTS) {
					hasAcceptTS = true
					lastAcceptTS = ts
				}
			case "rejected":
				st.status = "rejected"
				st.rejections++
			case "incomplete":
				st.status = "incomplete"
				if det, ok := openDetaches[taskName]; ok {
					recordInterruption(*det, ts, "detached_incomplete_predecessor")
					delete(openDetaches, taskName)
				} else {
					recordInterruption(openInterruption{
						seq:      e.Seq,
						taskName: taskName,
						kind:     "incomplete_predecessor",
						author:   e.Author,
						start:    ts,
						note:     "operational incomplete predecessor handoff (not a defect)",
					}, ts, "")
				}
				if len(openKills) > 0 {
					for _, k := range openKills {
						recordInterruption(*k, ts, "task_finalized_incomplete")
					}
					openKills = nil
				}
			case "superseded", "skipped":
				st.status = cls.VerdictKind
				skippedSet[taskName] = struct{}{}
			default:
				st.status = "finalized"
			}
		}
	}

	// Close any remaining open operational interruptions at the end of the observed span.
	for _, det := range openDetaches {
		recordInterruption(*det, maxTS, "open_at_log_end")
	}
	for _, k := range openKills {
		recordInterruption(*k, maxTS, "open_at_log_end")
	}
	// Close any unfinalized review interval at its latest recorded witness timestamp.
	for _, st := range tasks {
		if st.inReview && len(st.reviewWitnessEnd) > 0 {
			maxEnd := st.reviewStart
			for _, wEnd := range st.reviewWitnessEnd {
				if wEnd.After(maxEnd) {
					maxEnd = wEnd
				}
			}
			closeReview(st, maxEnd)
		}
	}

	spanStart := minTS
	spanEnd := maxTS
	if !hasLaunchTS {
		launchTS = spanStart
	}
	spanSec := spanEnd.Sub(spanStart).Seconds()
	if spanSec < 0 {
		spanSec = 0
	}

	acceptanceStatus := "unavailable"
	acceptanceTS := ""
	var launchToAcceptance *float64
	if hasAcceptTS {
		acceptanceStatus = "measured"
		acceptanceTS = lastAcceptTS.UTC().Format(time.RFC3339Nano)
		d := lastAcceptTS.Sub(launchTS).Seconds()
		if d < 0 {
			d = 0
		}
		v := roundSec(d)
		launchToAcceptance = &v
	}

	workWindow := unionDuration(allWorkIntervals)
	workWorker := sumDuration(allWorkIntervals)
	reviewWindow := unionDuration(allRevIntervals)
	reviewWitness := sumDuration(allWitIntervals)

	allActive := make([]interval, 0, len(allWorkIntervals)+len(allRevIntervals)+len(interruptIntvs))
	allActive = append(allActive, allWorkIntervals...)
	allActive = append(allActive, allRevIntervals...)
	allActive = append(allActive, interruptIntvs...)
	unionWall := unionDuration(allActive)

	allWorkAndWit := make([]interval, 0, len(allWorkIntervals)+len(allWitIntervals))
	allWorkAndWit = append(allWorkAndWit, allWorkIntervals...)
	allWorkAndWit = append(allWorkAndWit, allWitIntervals...)
	workAndWitUnion := unionDuration(allWorkAndWit)
	overlapSec := (workWorker + reviewWitness) - workAndWitUnion
	if overlapSec < 0 {
		overlapSec = 0
	}

	uncoveredGap := spanSec - unionWall
	if uncoveredGap < 0 {
		uncoveredGap = 0
	}

	sort.Slice(interruptItems, func(i, j int) bool {
		return interruptItems[i].Seq < interruptItems[j].Seq
	})
	interruptTotal := unionDuration(interruptIntvs)

	skipped := make([]string, 0, len(skippedSet))
	for name := range skippedSet {
		skipped = append(skipped, name)
	}
	sort.Strings(skipped)

	taskList := make([]*taskState, 0, len(tasks))
	for _, st := range tasks {
		taskList = append(taskList, st)
	}
	sort.Slice(taskList, func(i, j int) bool {
		if taskList[i].firstSeq != taskList[j].firstSeq {
			return taskList[i].firstSeq < taskList[j].firstSeq
		}
		return taskList[i].name < taskList[j].name
	})

	taskSummaries := make([]TaskSummary, 0, len(taskList))
	for _, st := range taskList {
		taskSummaries = append(taskSummaries, TaskSummary{
			TaskName:         st.name,
			Status:           st.status,
			Attempts:         st.attempts,
			Retries:          st.retries,
			Rejections:       st.rejections,
			WorkWindowSec:    roundSec(unionDuration(st.workIntervals)),
			WorkWorkerSec:    roundSec(sumDuration(st.workIntervals)),
			ReviewWindowSec:  roundSec(unionDuration(st.reviewIntervals)),
			ReviewWitnessSec: roundSec(sumDuration(st.witnessIntervals)),
			RetriedWorkSec:   roundSec(st.retriedWorkSec),
			Interruptions:    st.interruptions,
		})
	}

	cost := buildCostSummary(
		log.Cost,
		billableEnt,
		int64(len(parsed)),
		usdEntCount, sumUSD,
		inTokEntCount, sumInTok,
		outTokEntCount, sumOutTok,
		callsEntCount, sumCalls,
	)

	return Summary{
		HeadSeq:                  log.HeadSeq,
		EntryCount:               len(parsed),
		LaunchTS:                 launchTS.UTC().Format(time.RFC3339Nano),
		AcceptanceStatus:         acceptanceStatus,
		AcceptanceTS:             acceptanceTS,
		CalibrationMetric:        "launch_to_acceptance_sec: elapsed wall seconds from goal_created to final ACCEPTED task_finalized (equals span_wall_sec when acceptance is the final event; null when absent)",
		LaunchToAcceptanceSec:    launchToAcceptance,
		SpanStartTS:              spanStart.UTC().Format(time.RFC3339Nano),
		SpanEndTS:                spanEnd.UTC().Format(time.RFC3339Nano),
		SpanWallSec:              roundSec(spanSec),
		UnionWallSec:             roundSec(unionWall),
		WorkWindowSec:            roundSec(workWindow),
		WorkWorkerSec:            roundSec(workWorker),
		ReviewWindowSec:          roundSec(reviewWindow),
		ReviewWitnessSec:         roundSec(reviewWitness),
		RetriedWorkSec:           roundSec(totalRetriedSec),
		RetryCount:               totalRetries,
		OverlapSec:               roundSec(overlapSec),
		UncoveredGapSec:          roundSec(uncoveredGap),
		OperationalInterruptions: OperationalInterruptionsSummary{
			Count:            len(interruptItems),
			TotalDurationSec: roundSec(interruptTotal),
			Items:            interruptItems,
		},
		SkippedOrSupersededTasks: skipped,
		Cost:                     cost,
		Tasks:                    taskSummaries,
		Notes: []string{
			"span_wall_sec covers the full observed log window [span_start_ts, span_end_ts] used by union_wall_sec and uncovered_gap_sec.",
			"launch_to_acceptance_sec is reported separately and is null (acceptance_status=\"unavailable\") when no ACCEPTED finalization is present.",
			"operational_interruptions (MCP detach, member kill/respawn, incomplete predecessor handoff) are operational events and are never classified as defects.",
			"cost fields merge independently per metric (entry-level sums take precedence over top-level cost when present for that metric; missing fields stay null, never 0).",
		},
	}, nil
}

// buildCostSummary merges entry-level and optional top-level cost telemetry
// independently per metric. Precedence: entry-level sum wins for a metric when
// at least one entry supplies that metric; otherwise top-level supplies it if
// present; otherwise the field remains nil (never 0). An empty top-level object
// ({}) contributes no metrics and cannot upgrade partial or unavailable entry
// telemetry to measured.
func buildCostSummary(
	top *CostInput,
	billableEnt, totalEnt int64,
	usdEntCount int64, sumUSD float64,
	inTokEntCount int64, sumInTok int64,
	outTokEntCount int64, sumOutTok int64,
	callsEntCount int64, sumCalls int64,
) CostSummary {
	denom := billableEnt
	if denom == 0 {
		denom = totalEnt
	}

	topPartial := top != nil && top.Partial
	var (
		hasUSD, hasInTok, hasOutTok, hasCalls bool
		anyPartial                            bool
	)

	mergeMetric := func(entryCount int64, topPresent bool) (useTop, present bool) {
		if entryCount > 0 {
			if measuref5.ClassifyCostStatus(entryCount, denom, true) == "partial" {
				anyPartial = true
			}
			return false, true
		}
		if topPresent {
			if topPartial {
				anyPartial = true
			}
			return true, true
		}
		return false, false
	}

	var topUSD float64
	var topHasUSD bool
	if top != nil {
		topUSD, topHasUSD = coalesceFloat(top.USD, top.CostUSD)
	}
	if useTop, present := mergeMetric(usdEntCount, topHasUSD); present {
		hasUSD = true
		if useTop {
			sumUSD = topUSD
		}
	}

	topHasInTok := top != nil && top.InputTokens != nil
	if useTop, present := mergeMetric(inTokEntCount, topHasInTok); present {
		hasInTok = true
		if useTop {
			sumInTok = *top.InputTokens
		}
	}

	topHasOutTok := top != nil && top.OutputTokens != nil
	if useTop, present := mergeMetric(outTokEntCount, topHasOutTok); present {
		hasOutTok = true
		if useTop {
			sumOutTok = *top.OutputTokens
		}
	}

	topHasCalls := top != nil && top.ModelCalls != nil
	if useTop, present := mergeMetric(callsEntCount, topHasCalls); present {
		hasCalls = true
		if useTop {
			sumCalls = *top.ModelCalls
		}
	}

	if !hasUSD && !hasInTok && !hasOutTok && !hasCalls {
		return CostSummary{Status: "unavailable"}
	}
	status := "measured"
	if anyPartial || topPartial {
		status = "partial"
	}
	return finalizeCostSummary(status, hasUSD, sumUSD, hasInTok, sumInTok, hasOutTok, sumOutTok, hasCalls, sumCalls)
}

func finalizeCostSummary(
	status string,
	hasUSD bool, sumUSD float64,
	hasInTok bool, sumInTok int64,
	hasOutTok bool, sumOutTok int64,
	hasCalls bool, sumCalls int64,
) CostSummary {
	cs := CostSummary{Status: status}
	if status == "unavailable" {
		return cs
	}
	if hasUSD {
		v := roundCost(sumUSD)
		cs.USD = &v
	}
	if hasInTok {
		v := sumInTok
		cs.InputTokens = &v
	}
	if hasOutTok {
		v := sumOutTok
		cs.OutputTokens = &v
	}
	if hasCalls {
		v := sumCalls
		cs.ModelCalls = &v
	}
	return cs
}

func checkedAddInt64(a, b int64) (int64, error) {
	if b > 0 && a > math.MaxInt64-b {
		return 0, errors.New("sum overflow")
	}
	return a + b, nil
}

func coalesceFloat(a, b *float64) (float64, bool) {
	if a != nil {
		return *a, true
	}
	if b != nil {
		return *b, true
	}
	return 0, false
}

func validateOptionalCost(seq int64, usd, costUSD *float64, inTok, outTok, calls *int64) error {
	for _, f := range []*float64{usd, costUSD} {
		if f != nil {
			if math.IsNaN(*f) || math.IsInf(*f, 0) || *f < 0 {
				return fmt.Errorf("seq %d invalid USD cost value %v", seq, *f)
			}
		}
	}
	for _, n := range []*int64{inTok, outTok, calls} {
		if n != nil && *n < 0 {
			return fmt.Errorf("seq %d negative token/call count %d", seq, *n)
		}
	}
	return nil
}

func sumDuration(intvs []interval) float64 {
	var total float64
	for _, iv := range intvs {
		if iv.end.After(iv.start) {
			total += iv.end.Sub(iv.start).Seconds()
		}
	}
	return total
}

func unionDuration(intvs []interval) float64 {
	if len(intvs) == 0 {
		return 0
	}
	valid := make([]interval, 0, len(intvs))
	for _, iv := range intvs {
		if iv.end.After(iv.start) {
			valid = append(valid, iv)
		}
	}
	if len(valid) == 0 {
		return 0
	}
	sort.Slice(valid, func(i, j int) bool {
		if !valid[i].start.Equal(valid[j].start) {
			return valid[i].start.Before(valid[j].start)
		}
		return valid[i].end.Before(valid[j].end)
	})
	curStart := valid[0].start
	curEnd := valid[0].end
	var total float64
	for _, iv := range valid[1:] {
		if !iv.start.After(curEnd) {
			if iv.end.After(curEnd) {
				curEnd = iv.end
			}
		} else {
			total += curEnd.Sub(curStart).Seconds()
			curStart = iv.start
			curEnd = iv.end
		}
	}
	total += curEnd.Sub(curStart).Seconds()
	return total
}

func roundSec(v float64) float64 {
	return math.Round(v*1000) / 1000
}

func roundCost(v float64) float64 {
	return math.Round(v*1e6) / 1e6
}

func extractLeadingVerdict(verdict string) string {
	upper := strings.ToUpper(strings.TrimSpace(verdict))
	if strings.HasPrefix(upper, "FINALIZED TASK ") {
		if idx := strings.Index(upper, "\" ->"); idx >= 0 {
			return strings.TrimSpace(upper[idx+4:])
		}
		if idx := strings.Index(upper, "->"); idx >= 0 {
			return strings.TrimSpace(upper[idx+2:])
		}
	}
	return upper
}

func clampUTF8(s string, maxBytes int) string {
	s = strings.ToValidUTF8(s, "")
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}
