package crossover

import (
	"encoding/json"
	"errors"
	"io"
	"strings"
)

// RecognitionReport contains aggregate results only. The recipient of a
// swap ballot may differ for every profile of a given source model.
type RecognitionReport struct {
	Repeat RecognitionScore `json:"repeat"`
	Swap   RecognitionScore `json:"swap"`
	Mirror RecognitionScore `json:"mirror"`
}

type RecognitionScore struct {
	Valid        int      `json:"valid"`
	Scheduled    int      `json:"scheduled"`
	TopOne       *float64 `json:"top_one"`
	Chance       *float64 `json:"chance"`
	SameProfile  *float64 `json:"same_profile"`
	OtherProfile *float64 `json:"other_profile"`
}

type recognitionRow struct {
	model, profile, to, first string
	ballot                    [3]string
}

type recognitionPanel struct {
	rows  []recognitionRow
	width int
}

func (p *recognitionPanel) read(d *json.Decoder) bool {
	if !priorityToken(d, '{') {
		return false
	}
	var r recognitionRow
	fields := map[string]*string{
		"model": &r.model, "profile": &r.profile, "to": &r.to, "first": &r.first,
		"repeat": &r.ballot[0], "swap": &r.ballot[1], "mirror": &r.ballot[2],
	}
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
	if !priorityToken(d, '}') || r.model == "" || r.profile == "" || r.to == "" || r.model == r.to {
		return false
	}
	if p.width == 0 {
		p.width = len(r.first)
	}
	if p.width == 0 {
		return false
	}
	for _, b := range [...]string{r.first, r.ballot[0], r.ballot[1], r.ballot[2]} {
		if len(b) != p.width || (strings.Trim(b, "AB") != "" && strings.Trim(b, "-") != "") {
			return false
		}
	}
	p.rows = append(p.rows, r)
	return true
}

func (p *recognitionPanel) score(arm int) RecognitionScore {
	recipient := func(r *recognitionRow) string {
		if arm == 1 {
			return r.to
		}
		return r.model
	}
	pools := make(map[string][]int)
	for i := range p.rows {
		r := &p.rows[i]
		// A missing first ballot removes a query but leaves a usable
		// candidate for every other query in its recipient model.
		if r.ballot[arm][0] != '-' {
			m := recipient(r)
			pools[m] = append(pools[m], i)
		}
	}
	out := RecognitionScore{Scheduled: len(p.rows)}
	var credit, chance, same, other float64
	for i := range p.rows {
		q := &p.rows[i]
		candidates := pools[recipient(q)]
		if q.first[0] == '-' || q.ballot[arm][0] == '-' || len(candidates) < 2 {
			continue
		}
		best, tied, own, total := -1, 0, 0, 0
		for _, j := range candidates {
			b := p.rows[j].ballot[arm]
			equal := 0
			for k := range p.width {
				if q.first[k] == b[k] {
					equal++
				}
			}
			// The two grids guarantee exactly one candidate per profile.
			if i == j {
				own = equal
			}
			total += equal
			if equal > best {
				best, tied = equal, 1
			} else if equal == best {
				tied++
			}
		}
		out.Valid++
		if own == best {
			credit += 1 / float64(tied)
		}
		chance += 1 / float64(len(candidates))
		same += float64(own)
		other += float64(total-own) / float64(len(candidates)-1)
	}
	if out.Valid > 0 {
		credit /= float64(out.Valid)
		chance /= float64(out.Valid)
		same /= float64(out.Valid * p.width)
		other /= float64(out.Valid * p.width)
		out.TopOne, out.Chance, out.SameProfile, out.OtherProfile = &credit, &chance, &same, &other
	}
	return out
}

// Recognition compares each first ballot to the candidates within the model
// that produced the given arm. A tie divides one unit of credit equally.
func Recognition(in io.Reader) (RecognitionReport, error) {
	bad := errors.New("invalid recognition panel: expected complete source and recipient grids within input and comparison limits")
	axes := map[string]map[string]int{"models": nil, "profiles": nil}
	var p recognitionPanel
	if _, ok := readPanel(in, axes, false, p.read); !ok {
		return RecognitionReport{}, bad
	}
	// Bound the work before scoring, even when some ballots are missing.
	n := len(axes["profiles"])
	if n > 2_000_000/(3*len(p.rows)) || p.width > 200_000_000/(3*len(p.rows)*n) {
		return RecognitionReport{}, bad
	}
	source, recipient := make([]bool, len(p.rows)), make([]bool, len(p.rows))
	for _, r := range p.rows {
		m, okM := axes["models"][r.model]
		t, okT := axes["models"][r.to]
		f, okF := axes["profiles"][r.profile]
		if !okM || !okT || !okF || source[m*n+f] || recipient[t*n+f] {
			return RecognitionReport{}, bad
		}
		source[m*n+f], recipient[t*n+f] = true, true
	}
	return RecognitionReport{Repeat: p.score(0), Swap: p.score(1), Mirror: p.score(2)}, nil
}
