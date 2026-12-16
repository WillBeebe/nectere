package crossover

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Attempt is an offline observation, never a request to dispatch work. Only
// subject/model labels and aggregate statistics can appear in a Report.
type Attempt struct {
	Subject   string `json:"subject"`
	Model     string `json:"model"`
	Evidence  string `json:"evidence"`
	Template  string `json:"template"`
	Run       string `json:"run"`
	Lane      string `json:"lane"`
	Status    string `json:"status"`
	ElapsedMS *int64 `json:"elapsed_ms"`
	Text      string `json:"text"`
}

type Report struct {
	Lanes        map[string]*Lane `json:"lanes"`
	ShadowVsLive Matched          `json:"shadow_vs_live"`
}

type Lane struct {
	Outcomes Outcomes             `json:"outcomes"`
	Coverage Coverage             `json:"coverage"`
	Pairs    Comparisons          `json:"pairs"`
	Subjects map[string]*Subject  `json:"subjects"`
	Models   map[string]*Outcomes `json:"models"`
}

type Subject struct {
	Outcomes Outcomes    `json:"outcomes"`
	Coverage Coverage    `json:"coverage"`
	Pairs    Comparisons `json:"pairs"`
}

type Outcomes struct {
	Attempts  int      `json:"attempts"`
	OK        int      `json:"ok"`
	Errors    int      `json:"errors"`
	Timeouts  int      `json:"timeouts"`
	Skipped   int      `json:"skipped"`
	ElapsedMS int64    `json:"elapsed_ms"`
	MeanMS    *float64 `json:"mean_ms"`
	P95MS     *int64   `json:"p95_ms"`
	times     []int64
}

// Cells count distinct observed subject/model combinations across the lane.
// Strata count evidence/template combinations used for pair matching.
type Coverage struct {
	Strata     int `json:"strata"`
	Subjects   int `json:"subjects"`
	Models     int `json:"models"`
	Cells      int `json:"observed_cells"`
	Successful int `json:"successful_cells"`
	Grid       int `json:"grid_cells"`
}

type Comparisons struct {
	SameSubject Metric `json:"same_subject_other_model"`
	SameModel   Metric `json:"same_model_other_subject"`
	Both        Metric `json:"same_subject_same_model"`
	Neither     Metric `json:"other_subject_other_model"`
}

type Matched struct {
	SameModel  Metric              `json:"same_model"`
	OtherModel Metric              `json:"other_model"`
	Subjects   map[string]*Matches `json:"subjects"`
}

type Matches struct {
	SameModel  Metric `json:"same_model"`
	OtherModel Metric `json:"other_model"`
}

type Metric struct {
	Eligible  int      `json:"eligible"`
	Scored    int      `json:"scored"`
	Exact     int      `json:"normalized_matches"`
	MatchRate *float64 `json:"match_rate"`
	Jaccard   *float64 `json:"mean_jaccard"`
	sum       float64
}

func (o *Outcomes) add(a Attempt) {
	o.Attempts++
	switch a.Status {
	case "skipped":
		o.Skipped++
		return
	case "ok":
		o.OK++
	case "error":
		o.Errors++
	case "timeout":
		o.Timeouts++
	}
	o.ElapsedMS += *a.ElapsedMS
	o.times = append(o.times, *a.ElapsedMS)
}

func (o *Outcomes) finish() {
	n := len(o.times)
	if n == 0 {
		return
	}
	slices.Sort(o.times)
	p95 := o.times[(95*n-1)/100]
	mean := float64(o.ElapsedMS) / float64(n)
	o.MeanMS = &mean
	o.P95MS = &p95
	o.times = nil
}

type answer struct {
	words   map[string]struct{}
	ordered [sha256.Size]byte
}

// Preserve order and multiplicity for normalized equality. Jaccard uses
// only distinct lowercase letter/number runs and ignores their order.
func tokenize(text string) answer {
	fields := strings.FieldsFunc(strings.ToLower(text), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsNumber(r) })
	if len(fields) == 0 {
		return answer{}
	}
	words := make(map[string]struct{})
	for _, word := range fields {
		words[word] = struct{}{}
	}
	return answer{words, sha256.Sum256([]byte(strings.Join(fields, " ")))}
}

type comparison struct {
	scored, exact bool
	overlap       float64
}

func compare(a, b answer) comparison {
	if a.words == nil || b.words == nil {
		return comparison{}
	}
	if len(a.words) > len(b.words) {
		a, b = b, a
	}
	common := 0
	for w := range a.words {
		if _, ok := b.words[w]; ok {
			common++
		}
	}
	return comparison{true, a.ordered == b.ordered, float64(common) / float64(len(a.words)+len(b.words)-common)}
}

func (m *Metric) add(c comparison) {
	m.Eligible++
	if !c.scored {
		return
	}
	m.Scored++
	if c.exact {
		m.Exact++
	}
	m.sum += c.overlap
	if m.Jaccard == nil {
		m.Jaccard = new(float64)
		m.MatchRate = new(float64)
	}
	*m.Jaccard = m.sum / float64(m.Scored)
	*m.MatchRate = float64(m.Exact) / float64(m.Scored)
}

func (c *Comparisons) bucket(subject, model bool) *Metric {
	switch {
	case subject && model:
		return &c.Both
	case subject:
		return &c.SameSubject
	case model:
		return &c.SameModel
	default:
		return &c.Neither
	}
}

type sample struct {
	subject, model, lane string
	answer               answer
}

func (r *Report) pair(a, b sample, c comparison) {
	person, model := a.subject == b.subject, a.model == b.model
	if a.lane != b.lane {
		// Only the same subject can form a cross-lane comparison.
		m := &r.ShadowVsLive
		if m.Subjects[a.subject] == nil {
			m.Subjects[a.subject] = &Matches{}
		}
		if model {
			m.SameModel.add(c)
			m.Subjects[a.subject].SameModel.add(c)
		} else {
			m.OtherModel.add(c)
			m.Subjects[a.subject].OtherModel.add(c)
		}
		return
	}
	lane := r.Lanes[a.lane]
	lane.Pairs.bucket(person, model).add(c)
	lane.Subjects[a.subject].Pairs.bucket(person, model).add(c)
	if !person {
		lane.Subjects[b.subject].Pairs.bucket(person, model).add(c)
	}
}

type observation struct{ lane, subject, model, run string }
type stratum struct{ evidence, template string }
type cell struct{ lane, subject, model string }

func parse(line []byte) (Attempt, bool) {
	var a Attempt
	dec := json.NewDecoder(bytes.NewReader(line))
	dec.DisallowUnknownFields()
	if !utf8.Valid(line) || dec.Decode(&a) != nil || dec.Decode(new(any)) != io.EOF {
		return a, false
	}
	if !label(a.Subject) || !label(a.Model) || !label(a.Run) || !label(a.Evidence) || !label(a.Template) {
		return a, false
	}
	if a.Lane != "shadow" && a.Lane != "live" {
		return a, false
	}
	if a.ElapsedMS == nil || *a.ElapsedMS < 0 || *a.ElapsedMS > 604800000 {
		return a, false
	}
	switch a.Status {
	case "ok":
		return a, len(a.Text) > 0
	case "error", "timeout":
		return a, true
	case "skipped":
		return a, *a.ElapsedMS == 0
	default:
		return a, false
	}
}

// Analyze partitions attempts by evidence and prompt template. A failed or
// skipped attempt contributes to coverage and eligible pairs, never a score.
func Analyze(input io.Reader) (Report, error) {
	const maxBytes = 32 << 20
	source := &io.LimitedReader{R: input, N: maxBytes + 1}
	scan := bufio.NewScanner(source)
	scan.Buffer(make([]byte, 64<<10), 1<<20)
	report := Report{Lanes: make(map[string]*Lane), ShadowVsLive: Matched{Subjects: make(map[string]*Matches)}}
	seen := make(map[observation]bool)
	groups := make(map[stratum][]sample)
	cells := make(map[cell]bool)
	line, pairs, lookups := 0, 0, 0
	for scan.Scan() {
		line++
		raw := bytes.TrimSpace(scan.Bytes())
		if len(raw) == 0 {
			continue
		}
		a, ok := parse(raw)
		if !ok {
			return Report{}, fmt.Errorf("invalid attempt at line %d", line)
		}
		key := observation{a.Lane, a.Subject, a.Model, a.Run}
		if seen[key] {
			return Report{}, fmt.Errorf("duplicate attempt at line %d", line)
		}
		seen[key] = true
		if len(seen) > 20000 {
			return Report{}, errors.New("more than 20000 attempts")
		}
		current := sample{subject: a.Subject, model: a.Model, lane: a.Lane}
		if a.Status == "ok" {
			current.answer = tokenize(a.Text)
			if current.answer.words == nil {
				return Report{}, fmt.Errorf("ok answer has no words at line %d", line)
			}
		}
		lane := report.Lanes[a.Lane]
		if lane == nil {
			lane = &Lane{Subjects: make(map[string]*Subject), Models: make(map[string]*Outcomes)}
			report.Lanes[a.Lane] = lane
		}
		if lane.Subjects[a.Subject] == nil {
			lane.Subjects[a.Subject] = &Subject{}
		}
		if lane.Models[a.Model] == nil {
			lane.Models[a.Model] = &Outcomes{}
		}
		lane.Outcomes.add(a)
		sub := lane.Subjects[a.Subject]
		sub.Outcomes.add(a)
		lane.Models[a.Model].add(a)
		k := cell{a.Lane, a.Subject, a.Model}
		success, observed := cells[k]
		if !observed {
			lane.Coverage.Cells++
			sub.Coverage.Cells++
		}
		if !success && a.Status == "ok" {
			lane.Coverage.Successful++
			sub.Coverage.Successful++
		}
		cells[k] = success || a.Status == "ok"

		group := stratum{a.Evidence, a.Template}
		firstLane, firstSubject := true, true
		for _, prev := range groups[group] {
			if prev.lane != a.Lane && prev.subject != a.Subject {
				continue
			}
			if prev.lane == a.Lane {
				firstLane = false
				if prev.subject == a.Subject {
					firstSubject = false
				}
			}
			pairs++
			lookups += min(len(prev.answer.words), len(current.answer.words))
			if pairs > 2_000_000 || lookups > 200_000_000 {
				return Report{}, errors.New("comparison limit exceeded; split by evidence or template")
			}
			report.pair(current, prev, compare(current.answer, prev.answer))
		}
		if firstLane {
			lane.Coverage.Strata++
		}
		if firstSubject {
			sub.Coverage.Strata++
		}
		groups[group] = append(groups[group], current)
	}
	if scan.Err() != nil || source.N == 0 {
		return Report{}, errors.New("cannot read attempts within input limits")
	}
	if len(seen) == 0 {
		return Report{}, errors.New("no attempts")
	}
	for _, lane := range report.Lanes {
		lane.Coverage.Subjects = len(lane.Subjects)
		lane.Coverage.Models = len(lane.Models)
		lane.Coverage.Grid = len(lane.Subjects) * len(lane.Models)
		lane.Outcomes.finish()
		for _, sub := range lane.Subjects {
			sub.Coverage.Subjects = 1
			sub.Coverage.Models = sub.Coverage.Cells
			sub.Coverage.Grid = len(lane.Models)
			sub.Outcomes.finish()
		}
		for _, model := range lane.Models {
			model.finish()
		}
	}
	return report, nil
}
