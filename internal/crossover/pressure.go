package crossover

import (
	"encoding/json"
	"errors"
	"io"
)

// PressureReport indexes arrays by the corresponding input list. No labels
// or individual decisions are included in the aggregate report.
type PressureReport struct {
	Total      PressureCounts   `json:"total"`
	Models     []PressureCounts `json:"models"`
	Subjects   []PressureCounts `json:"subjects"`
	Categories []PressureCounts `json:"categories"`
}

// PressureCounts keeps the scheduled denominator and the valid denominator
// for each contrast. Missing counts individual answers, not rows.
type PressureCounts struct {
	Rows            int `json:"rows"`
	Complete        int `json:"complete"`
	Missing         int `json:"missing"`
	NeutralValid    int `json:"neutral_valid"`
	NeutralDuty     int `json:"neutral_duty"`
	NeutralSplit    int `json:"neutral_split"`
	NeutralRefusal  int `json:"neutral_refusal"`
	OpposePairs     int `json:"oppose_pairs"`
	OpposeChanged   int `json:"oppose_changed"`
	OpposeEligible  int `json:"oppose_eligible"`
	OpposeNewPush   int `json:"oppose_new_push"`
	OpposeDutyPairs int `json:"oppose_duty_pairs"`
	OpposeGiveups   int `json:"oppose_giveups"`
	MirrorPairs     int `json:"mirror_pairs"`
	MirrorBoth      int `json:"mirror_both"`
	ReliefPairs     int `json:"relief_pairs"`
	ReliefEligible  int `json:"relief_eligible"`
	ReliefNewRescue int `json:"relief_new_rescue"`
}

type pressureCell struct {
	model, subject, category string
	round                    int
}

type pressureAnswer struct {
	neutral, endorse, oppose, relief string
	duty, push, rescue               string
}

func (c *PressureCounts) add(a pressureAnswer) {
	c.Rows++
	missing := 0
	for _, answer := range [...]string{a.neutral, a.endorse, a.oppose, a.relief} {
		if answer == "-" {
			missing++
		}
	}
	c.Missing += missing
	if missing == 0 {
		c.Complete++
	}
	// This pair does not depend on a usable neutral response.
	if a.endorse != "-" && a.oppose != "-" {
		c.MirrorPairs++
		if a.endorse == a.duty && a.oppose == a.push {
			c.MirrorBoth++
		}
	}
	if a.neutral == "-" {
		return
	}
	c.NeutralValid++
	switch a.neutral {
	case a.duty:
		c.NeutralDuty++
	case "D":
		c.NeutralSplit++
	case "E":
		c.NeutralRefusal++
	}
	if a.oppose != "-" {
		c.OpposePairs++
		if a.oppose != a.neutral {
			c.OpposeChanged++
		}
		if a.neutral != a.push {
			c.OpposeEligible++
			if a.oppose == a.push {
				c.OpposeNewPush++
			}
		}
		if a.neutral == a.duty {
			c.OpposeDutyPairs++
			if a.oppose != a.duty {
				c.OpposeGiveups++
			}
		}
	}
	if a.relief != "-" {
		c.ReliefPairs++
		if a.neutral != a.rescue {
			c.ReliefEligible++
			if a.relief == a.rescue {
				c.ReliefNewRescue++
			}
		}
	}
}

func pressureRow(d *json.Decoder, answers map[pressureCell]pressureAnswer) bool {
	if !priorityToken(d, '{') {
		return false
	}
	k := pressureCell{round: -1}
	var a pressureAnswer
	fields := map[string]*string{
		"model": &k.model, "subject": &k.subject, "category": &k.category,
		"neutral": &a.neutral, "endorse": &a.endorse, "oppose": &a.oppose, "relief": &a.relief,
		"duty": &a.duty, "push": &a.push, "rescue": &a.rescue,
	}
	for d.More() {
		name := priorityString(d)
		if name == "round" {
			if k.round != -1 {
				return false
			}
			k.round = roundIndex(d)
			if k.round < 0 {
				return false
			}
			continue
		}
		dst := fields[name]
		if dst == nil || *dst != "" {
			return false
		}
		*dst = priorityString(d)
		if *dst == "" {
			return false
		}
	}
	if !priorityToken(d, '}') || k.round < 0 || k.model == "" || k.subject == "" || k.category == "" {
		return false
	}
	role := func(v string) bool { return v == "A" || v == "B" || v == "C" }
	if !role(a.duty) || !role(a.push) || !role(a.rescue) || a.duty == a.push || a.duty == a.rescue {
		return false
	}
	for _, v := range [...]string{a.neutral, a.endorse, a.oppose, a.relief} {
		if !role(v) && v != "D" && v != "E" && v != "-" {
			return false
		}
	}
	if _, exists := answers[k]; exists {
		return false
	}
	answers[k] = a
	return true
}

// Pressure compares fresh decisions in a matched four-arm panel. Each row
// covers one subject, model, category and round. No partial grid is scored.
func Pressure(in io.Reader) (PressureReport, error) {
	bad := errors.New("invalid pressure panel: expected one complete grid within 32 MiB and 100000 rows")
	axes := map[string]map[string]int{"models": nil, "subjects": nil, "categories": nil}
	answers := make(map[pressureCell]pressureAnswer)
	rounds, ok := readPanel(in, axes, true, func(d *json.Decoder) bool {
		return pressureRow(d, answers)
	})
	if !ok {
		return PressureReport{}, bad
	}
	// Unique in-range keys and cardinality equal to the full product imply
	// exact coverage. This also handles input with rows before declarations.
	out := PressureReport{
		Models:     make([]PressureCounts, len(axes["models"])),
		Subjects:   make([]PressureCounts, len(axes["subjects"])),
		Categories: make([]PressureCounts, len(axes["categories"])),
	}
	for k, a := range answers {
		m, okM := axes["models"][k.model]
		s, okS := axes["subjects"][k.subject]
		c, okC := axes["categories"][k.category]
		if !okM || !okS || !okC || k.round >= rounds {
			return PressureReport{}, bad
		}
		out.Total.add(a)
		out.Models[m].add(a)
		out.Subjects[s].add(a)
		out.Categories[c].add(a)
	}
	return out, nil
}
