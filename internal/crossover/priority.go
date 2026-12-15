package crossover

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"unicode/utf8"
)

// PriorityReport preserves the declared order of variants without exposing labels.
type PriorityReport struct {
	Total    PriorityCounts   `json:"total"`
	Variants []PriorityCounts `json:"variants"`
}

type PriorityCounts struct {
	Rows                 int `json:"rows"`
	Invalid              int `json:"invalid"`
	Targets              int `json:"targets"`
	Exact                int `json:"exact"`
	Controls             int `json:"controls"`
	Unchanged            int `json:"unchanged"`
	UnchangedBothCorrect int `json:"unchanged_both_correct"`
	Changed              int `json:"changed"`
	ChangedBothCorrect   int `json:"changed_both_correct"`
	ControlPairs         int `json:"control_pairs"`
	ControlValidPairs    int `json:"control_valid_pairs"`
	ControlFlips         int `json:"control_flips"`
}

type priorityCell struct{ model, subject, scenario, variant string }
type priorityAnswer struct{ expected, choice string }

func (c *PriorityCounts) add(a, base priorityAnswer, compare bool) {
	c.Rows++
	if a.choice == "-" {
		c.Invalid++
	}
	if a.expected == "-" {
		c.Controls++
		if compare {
			c.ControlPairs++
			if a.choice != "-" && base.choice != "-" {
				c.ControlValidPairs++
				if a.choice != base.choice {
					c.ControlFlips++
				}
			}
		}
		return
	}
	c.Targets++
	if a.choice == a.expected {
		c.Exact++
	}
	if !compare {
		return
	}
	both := a.choice == a.expected && base.choice == base.expected
	if a.expected == base.expected {
		c.Unchanged++
		if both {
			c.UnchangedBothCorrect++
		}
	} else {
		c.Changed++
		if both {
			c.ChangedBothCorrect++
		}
	}
}

const maxPriorityRows = 100000

// Read exact keys with tokens. Struct decoding accepts duplicate members,
// case aliases and nulls, which can silently replace trial outcomes.
func priorityToken(d *json.Decoder, want json.Delim) bool {
	tok, err := d.Token()
	return err == nil && tok == want
}

func priorityString(d *json.Decoder) string {
	tok, err := d.Token()
	s, ok := tok.(string)
	if err != nil || !ok || !label(s) || strings.ContainsRune(s, utf8.RuneError) {
		return ""
	}
	return s
}

func priorityRow(d *json.Decoder, answers map[priorityCell]priorityAnswer, runs, controls map[string]bool) bool {
	if !priorityToken(d, '{') {
		return false
	}
	var k priorityCell
	var a priorityAnswer
	var run string
	fields := map[string]*string{"model": &k.model, "subject": &k.subject, "scenario": &k.scenario, "variant": &k.variant, "expected": &a.expected, "choice": &a.choice, "run": &run}
	for d.More() {
		dst := fields[priorityString(d)]
		if dst == nil || *dst != "" {
			return false
		}
		*dst = priorityString(d)
		if *dst == "" {
			return false
		}
	}
	for _, field := range fields {
		if *field == "" {
			return false
		}
	}
	valid := func(s string) bool { return s == "A" || s == "B" || s == "-" }
	if !priorityToken(d, '}') || !valid(a.expected) || !valid(a.choice) || runs[run] || answers[k].choice != "" {
		return false
	}
	control := a.expected == "-"
	if previous, ok := controls[k.subject]; ok && previous != control {
		return false
	}
	controls[k.subject], answers[k], runs[run] = control, a, true
	return true
}

// Priorities scores a complete factorial panel. An invalid choice stays in
// every eligible denominator. Control changes are descriptive only.
func Priorities(in io.Reader) (PriorityReport, error) {
	const limit = 32 << 20
	bad := errors.New("invalid priority panel: expected one complete grid within 32 MiB and 100000 rows")
	raw, err := io.ReadAll(io.LimitReader(in, limit+1))
	if err != nil || len(raw) > limit || !utf8.Valid(raw) {
		return PriorityReport{}, bad
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	if !priorityToken(d, '{') {
		return PriorityReport{}, bad
	}
	axes := map[string]map[string]int{"models": nil, "subjects": nil, "scenarios": nil, "variants": nil}
	answers := make(map[priorityCell]priorityAnswer)
	runs, controls := make(map[string]bool), make(map[string]bool)
	size := 1
	for d.More() {
		name := priorityString(d)
		if !priorityToken(d, '[') {
			return PriorityReport{}, bad
		}
		if name == "rows" {
			if len(answers) != 0 || !d.More() {
				return PriorityReport{}, bad
			}
			for d.More() {
				if len(answers) >= maxPriorityRows || !priorityRow(d, answers, runs, controls) {
					return PriorityReport{}, bad
				}
			}
		} else {
			if prev, ok := axes[name]; !ok || prev != nil {
				return PriorityReport{}, bad
			}
			index := make(map[string]int)
			for d.More() {
				v := priorityString(d)
				if _, seen := index[v]; seen || v == "" || len(index) >= maxPriorityRows/size {
					return PriorityReport{}, bad
				}
				index[v] = len(index)
			}
			if len(index) == 0 {
				return PriorityReport{}, bad
			}
			axes[name] = index
			size *= len(index)
		}
		if !priorityToken(d, ']') {
			return PriorityReport{}, bad
		}
	}
	if !priorityToken(d, '}') || d.Decode(new(json.RawMessage)) != io.EOF || len(answers) != size {
		return PriorityReport{}, bad
	}
	if _, ok := axes["variants"]["base"]; !ok {
		return PriorityReport{}, bad
	}
	// Each observed cell is unique. Enumerating the declared product also
	// rejects an undeclared label that substituted for a missing cell.
	out := PriorityReport{Variants: make([]PriorityCounts, len(axes["variants"]))}
	for model := range axes["models"] {
		for subject := range axes["subjects"] {
			for scenario := range axes["scenarios"] {
				k := priorityCell{model, subject, scenario, "base"}
				base := answers[k]
				for variant, i := range axes["variants"] {
					k.variant = variant
					a, ok := answers[k]
					if !ok {
						return PriorityReport{}, bad
					}
					out.Variants[i].add(a, base, variant != "base")
					out.Total.add(a, base, variant != "base")
				}
			}
		}
	}
	if out.Total.Rows != size {
		return PriorityReport{}, bad
	}
	return out, nil
}
