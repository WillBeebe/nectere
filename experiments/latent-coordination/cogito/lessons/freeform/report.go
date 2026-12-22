package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/lessons/freeform/scoring"
	ff "github.com/WillBeebe/nectere/v2/internal/cogitamus/freeform"
)

type judgment struct {
	A      []string `json:"a"`
	B      []string `json:"b"`
	Winner string   `json:"winner"`
	Reason string   `json:"reason"`
}
type verdict struct {
	Student  []string `json:"student"`
	Baseline []string `json:"baseline"`
	Winner   string   `json:"winner"`
	Reason   string   `json:"reason"`
}
type review struct {
	Student  int       `json:"student"`
	Baseline int       `json:"baseline"`
	Total    int       `json:"total"`
	Cases    []verdict `json:"cases"`
}

func unblind(cases []planCase, replies []judgment) review {
	if len(cases) != len(replies) {
		panic("incomplete judgments")
	}
	out := review{}
	first := blind("", cases)
	for i, j := range replies {
		if !slices.Contains([]string{"a", "b", "tie"}, j.Winner) || strings.TrimSpace(j.Reason) == "" {
			panic("invalid judgment")
		}
		c := cases[i]
		v := verdict{j.A, j.B, "tie", j.Reason}
		if !first[i] {
			v.Student, v.Baseline = v.Baseline, v.Student
		}
		if j.Winner != "tie" {
			v.Winner = "baseline"
			if (j.Winner == "a") == first[i] {
				v.Winner = "student"
			}
		}
		for _, credit := range [][]string{v.Student, v.Baseline} {
			for k, id := range credit {
				if slices.Contains(credit[:k], id) || !slices.ContainsFunc(c.Reference, func(t task) bool { return id == t.ID }) {
					panic("invalid reference credit")
				}
			}
		}
		if len(v.Student) > len(c.Student) || len(v.Baseline) > len(c.Baseline) {
			panic("too many task credits")
		}
		out.Total += len(c.Reference)
		out.Student += len(v.Student)
		out.Baseline += len(v.Baseline)
		out.Cases = append(out.Cases, v)
	}
	return out
}

func read[T any](path string) T {
	var v T
	check(json.Unmarshal(load(path), &v))
	return v
}

// This is conditional on the frozen role alignment. It is the maximum
// possible credit from rewiring alone without editing any task.
func available(c planCase) int {
	ids := map[string]bool{}
	for _, id := range c.Alignment["student"] {
		if id != 0 {
			ids[c.Reference[id-1].ID] = true
		}
	}
	n := 0
	for _, t := range c.Reference {
		if ids[t.ID] {
			for _, p := range t.Depends {
				if ids[p] {
					n++
				}
			}
		}
	}
	return n
}

type independent struct {
	Summary metric       `json:"summary"`
	Cases   []comparison `json:"cases"`
}
type comparison struct {
	Tasks     []task `json:"tasks"`
	Score     metric `json:"score"`
	Alignment []int  `json:"alignment"`
}

func compareSecond(cases []planCase, other []ff.Lesson) independent {
	if len(cases) != len(other) {
		panic("incomplete second coordinator")
	}
	var res independent
	var scores []metric
	for i, c := range cases {
		o := other[i]
		if o.Goal != c.Goal || o.Constraints != c.Constraints {
			panic(fmt.Sprintf("reference request %d does not match", i+1))
		}
		m, a := scoring.Compare(o.Tasks, c.Reference)
		scores = append(scores, m)
		res.Cases = append(res.Cases, comparison{o.Tasks, m, a})
	}
	res.Summary = scoring.Pool(scores)
	return res
}
func report(dir string) {
	path := func(file string) string { return filepath.Join(dir, file) }
	r := read[result](path("results.json"))
	review := unblind(r.Cases, read[[]judgment](path("judgments.json")))
	save(path("review.json"), review)
	var wins = map[string]int{}
	for _, v := range review.Cases {
		wins[v.Winner]++
	}
	fmt.Printf("Review %v, student %d and release %d of %d\n", wins, review.Student, review.Baseline, review.Total)
	count, none := 0, 0
	for _, c := range r.Cases {
		count += available(c)
		if c.Scores["student"].Links == 0 {
			none++
		}
	}
	fmt.Printf("Available direct edges %d, cases recovering no links %d\n", count, none)
	second := compareSecond(r.Cases, must(ff.Decode(bytes.NewReader(load(path("independent.json"))))))
	fmt.Printf("Coordinator agreement %+v\n", second.Summary)
	short := paraphrase(dir, r.Cases)
	save(path("sensitivity.json"), short)
	fmt.Printf("Concise requests %d–%d words, %+v, difference interval %.4f\n", short.Shortest, short.Longest, short.Summary, short.DeltaCI)
	timing := read[map[string]any](path("local.json"))
	timing["signed"] = read[map[string]any](path("signed.json"))
	if timing["signed"].(map[string]any)["proofs_verified"] != float64(3*len(r.Cases)) {
		panic("incomplete signed run")
	}
	page := string(load("report.html.tmpl"))
	parts := map[string]any{"RESULTS": r, "TIMING": timing, "REVIEW": review, "SECOND": second, "AVAILABLE": count, "NONE": none, "SHORT": fmt.Sprintf("%.1f%%", 100*short.Summary.Score), "FAMILIES": read[map[string]any](path("families.json"))}
	for key, value := range parts {
		token := "@@" + key + "@@"
		if strings.Count(page, token) != 1 {
			panic("missing report token " + key)
		}
		page = strings.Replace(page, token, string(must(json.Marshal(value))), 1)
	}
	check(os.WriteFile("graph-lab.html", []byte(page), 0644))
}
