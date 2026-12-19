// Command score compares the original judge and the retrospective probes.
// Run it in the private study directory after verified scoring. Publish
// only case IDs, arms and pass/fail observations.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
)

type item struct {
	Pair, Generations, SignedChecks     int
	Case, Arm                           string
	Completed, FinalSpecificationDefect bool
}
type grade struct{ Pass *bool }
type issue struct {
	Case, Arm     string
	Generation    int
	FinalAccepted bool
}
type counts struct {
	Submissions, SpecificationObjections                                             int
	Assigned, Accepted, FirstPassed, FirstPassedWithProbes, AcceptedPassedWithProbes int
}
type report struct {
	CasesSHA256        string
	Arms               map[string]*counts
	AdditionalFailures []issue
}

func read(name string) []byte {
	b, err := os.ReadFile(name)
	if err != nil {
		panic(err)
	}
	return b
}

func passed(path string) bool {
	var g grade
	if err := json.Unmarshal(read(path), &g); err != nil || g.Pass == nil {
		panic("missing grade " + path)
	}
	return *g.Pass
}

func main() {
	var data struct{ Observations []item }
	if err := json.Unmarshal(read("results.json"), &data); err != nil || len(data.Observations) != 100 {
		panic("incomplete trial")
	}
	out := report{CasesSHA256: fmt.Sprintf("%x", sha256.Sum256(read("supp/cases.json"))), Arms: map[string]*counts{"assist": {}, "forecast": {}}, AdditionalFailures: []issue{}}
	for i, r := range data.Observations {
		row := out.Arms[r.Arm]
		if row == nil || r.Pair != i/2+1 || r.SignedChecks == 0 || r.Generations < 1 || r.Generations > 3 || r.Case != fmt.Sprintf("c%02d", r.Pair) || data.Observations[i^1].Arm == r.Arm {
			panic("unexpected receipt")
		}
		row.Assigned++
		if r.Completed {
			row.Accepted++
		}
		for n := 1; n <= r.Generations; n++ {
			base := fmt.Sprintf("trials/%03d/%d", i+1, n)
			if r.FinalSpecificationDefect && n == r.Generations {
				if _, err := os.Stat(base + ".go.txt"); r.Completed || n != 3 || !os.IsNotExist(err) {
					panic("invalid objection receipt")
				}
				row.SpecificationObjections++
				continue
			}
			row.Submissions++
			if !bytes.Equal(read(base+".go.txt"), read("supp/"+base+".go.txt")) {
				panic("submission changed")
			}
			initial := passed(base + ".score")
			extended := passed("supp/" + base + ".score")
			if !initial && extended {
				panic("original failure disappeared")
			}
			final := r.Completed && n == r.Generations
			if final && !initial {
				panic("accepted failing grade")
			}
			if n == 1 && initial {
				row.FirstPassed++
			}
			if n == 1 && extended {
				row.FirstPassedWithProbes++
			}
			if final && extended {
				row.AcceptedPassedWithProbes++
			}
			if initial && !extended {
				out.AdditionalFailures = append(out.AdditionalFailures, issue{r.Case, r.Arm, n, final})
			}
		}
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(out); err != nil {
		panic(err)
	}
}
