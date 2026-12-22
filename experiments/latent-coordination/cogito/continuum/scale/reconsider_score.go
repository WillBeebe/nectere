package main

import (
	"compress/bzip2"
	"compress/gzip"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/cogitamus/meaning"
	rc "github.com/WillBeebe/nectere/v2/cogitamus/reconsider"
)

type reviewLogits struct {
	gpuReply
	Where   float64   `json:"where"`
	Subject []float64 `json:"subject"`
}

func unzipReview(path string, dst any) string {
	f, e := os.Open(path)
	must(e)
	defer f.Close()
	var r io.Reader
	if strings.HasSuffix(path, ".bz2") {
		r = bzip2.NewReader(f)
	} else {
		gz, e := gzip.NewReader(f)
		must(e)
		defer gz.Close()
		r = gz
	}
	b, e := io.ReadAll(io.LimitReader(r, 16<<20))
	must(e)
	must(json.Unmarshal(b, dst))
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

func reviewReplay(dir string) ([]probe, []rc.Hearing, []string, int) {
	reviewPrepare(dir)
	var timing struct {
		Inputs     string `json:"inputs_sha256"`
		Scores     string `json:"scores_sha256"`
		Weights    string `json:"weights_sha256"`
		Rows       int
		DType      string
		Parameters int
	}
	read(reviewPanel+"timing.json", &timing)
	var replies []reviewLogits
	rows, names := reviewQuestions()
	hash := unzipReview(reviewPanel+"scores.json.bz2", &replies)
	if timing.Scores != hash || timing.Inputs != digest(dir+"/inputs.json") || timing.Weights != "f64b89ebc8e70d210e9de78dea3204e1c7d908ec2cffd84b12f34edeb438cff1" || timing.DType != "bfloat16" || timing.Parameters != 1000379924 || len(rows) != len(replies) || timing.Rows != len(rows) {
		panic("wrong review data")
	}
	var prior struct{ Billion []gpuReply }
	unzipReview("billion/replay/bf16.json.gz", &prior)
	if len(prior.Billion) != 504 {
		panic("prior")
	}
	var hearing []rc.Hearing
	matches := 0
	for i, p := range rows {
		w := tokens(p.Text)
		r := replies[i]
		if len(w) != len(r.Subject) || r.Where < 0 || r.Where > 1 || slices.ContainsFunc(r.Subject, func(x float64) bool { return x < 0 || x > 1 }) {
			panic("invalid evidence")
		}
		f := r.prediction(w, "bf16", i)
		hearing = append(hearing, rc.Hearing{Words: w, First: f.Frame, Where: r.Where, Subject: r.Subject})
		if i < len(prior.Billion) {
			old := prior.Billion[i]
			if *old.Op == *r.Op && slices.Equal(old.Tags, r.Tags) {
				matches++
			}
		}
	}
	return rows[504:], hearing[504:], names, matches
}

type reviewChoice struct {
	Item  string  `json:"item,omitempty"`
	Retry bool    `json:"retry,omitempty"`
	Score float64 `json:"score,omitempty"`
	Lead  float64 `json:"lead,omitempty"`
}
type reviewCase struct {
	Index    int                     `json:"index"`
	Text     string                  `json:"text"`
	Expected string                  `json:"expected"`
	First    meaning.Frame           `json:"first"`
	Actions  map[string]reviewChoice `json:"actions"`
}

type reviewMethods struct {
	text, learned rc.Gate
	canonical     map[string]meaning.Frame
}

var reviewArms = []string{"raw", "unique", "text", "learned", "strict"}

func (m reviewMethods) classify(h rc.Hearing, names []string) map[string]reviewChoice {
	choices := map[string]reviewChoice{
		"raw":    {Item: rc.Item(h.First, names)},
		"unique": {Item: rc.Unique(h.Words, names)},
	}
	// This diagnostic ablation has no 1B output, even on retry.
	text := m.text.Decide(rc.Hearing{Words: h.Words}, names, true, false)
	choices["text"] = reviewChoice{Item: text.Item, Score: text.Score, Lead: text.Lead}
	for _, key := range []string{"learned", "strict"} {
		d := m.learned.Decide(h, names, true, key == "strict")
		f := d.Resolve(h.First, func(item string) meaning.Frame { return m.canonical[item] })
		choices[key] = reviewChoice{rc.Item(f, names), d.Retry, d.Score, d.Lead}
	}
	return choices
}

type reviewStat struct {
	Positive int `json:"positive"`
	Exact    int `json:"exact"`
	Wrong    int `json:"wrong"`
	Decline  int `json:"declined"`
	Negative int `json:"negative"`
	False    int `json:"false_requests"`
	Retry    int `json:"retries"`
	Gained   int `json:"gained_over_raw"`
	Lost     int `json:"lost_from_raw"`
}

func reviewSummary(cases []reviewCase) map[string]reviewStat {
	out := map[string]reviewStat{}
	for _, c := range cases {
		for _, method := range reviewArms {
			s := out[method]
			a := c.Actions[method]
			if a.Retry {
				s.Retry++
			}
			if c.Expected == "" {
				s.Negative++
				if a.Item != "" {
					s.False++
				}
			} else {
				s.Positive++
				if a.Item == c.Expected {
					s.Exact++
					if c.Actions["raw"].Item != a.Item {
						s.Gained++
					}
				} else {
					if c.Actions["raw"].Item == c.Expected {
						s.Lost++
					}
					if a.Item == "" {
						s.Decline++
					} else {
						s.Wrong++
					}
				}
			}
			out[method] = s
		}
	}
	return out
}
func (m reviewMethods) cases(rows []probe, h []rc.Hearing, names []string, start, end int) []reviewCase {
	out := make([]reviewCase, 0, end-start)
	for i := start; i < end; i++ {
		p := rows[i]
		if p.Op != "where" && p.Op != "unknown" || p.Op == "where" && !slices.Contains(names, p.Subject) || p.Op == "unknown" && p.Subject != "" {
			panic("bad label")
		}
		out = append(out, reviewCase{i - start, p.Text, p.Subject, h[i].First, m.classify(h[i], names)})
	}
	return out
}

func reviewStudy(dir string) {
	rows, hs, names, parity := reviewReplay(dir)
	canonical := map[string]meaning.Frame{}
	for i, name := range append(slices.Clone(names), reviewKinds...) {
		canonical[name] = hs[reviewRows+288+i].First
	}
	var train []rc.Example
	for i := range reviewFit {
		train = append(train, rc.Example{Hearing: hs[i], Target: rows[i].Subject})
	}
	methods := reviewMethods{rc.Fit(train, names, false), rc.Fit(train, names, true), canonical}
	save(dir+"/gate.json", methods.learned)
	save(dir+"/text.json", methods.text)
	reports := map[string]map[string]reviewStat{}
	reports["validation"] = reviewSummary(methods.cases(rows, hs, names, reviewFit, reviewRows))
	cases := map[string][]reviewCase{}
	start := reviewRows
	for _, k := range []string{"original_clean", "original_voice", "challenge_clean", "challenge_voice"} {
		n := 48
		if start >= reviewRows+96 {
			n = 96
		}
		audit := methods.cases(rows, hs, reviewKinds, start, start+n)
		if n == 48 {
			audit = audit[6:]
		} // keep the original matched 42 recordings
		cases[k] = audit
		reports[k] = reviewSummary(audit)
		start += n
	}
	_, err := alignedWER(rows[reviewRows:reviewRows+48], rows[reviewRows+48:reviewRows+96])
	must(err)
	wer, err := alignedWER(rows[reviewRows+96:reviewRows+192], rows[reviewRows+192:reviewRows+288])
	must(err)
	save(dir+"/cases.json", cases)
	hashes := map[string]string{}
	for _, f := range []string{"gate.json", "text.json", "cases.json"} {
		hashes[f] = digest(dir + "/" + f)
	}
	for _, f := range []string{"challenge.jsonl", "challenge_kokoro.jsonl", "timing.json", "PLAN.md"} {
		hashes[f] = digest(reviewPanel + f)
	}
	hashes["graph"] = digest("../lookahead/future.json")
	hashes["original_voice"] = digest("experience/routes_kokoro.jsonl")
	hashes["original_clean"] = digest("experience/routes.jsonl")
	save(dir+"/results.json", map[string]any{"graph": reviewSearch(cases), "challenge_seed": challengeSeed, "stress_seed": stressSeed, "language": reports, "prior_matches": parity, "challenge_wer": wer, "seed": reviewSeed, "training": reviewFit, "heldout": reviewRows - reviewFit, "digests": hashes, "canonical": canonical})
	fmt.Println("archived 504-operation/tag matches", parity)
}
