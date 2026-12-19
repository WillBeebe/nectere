package main

import (
	"fmt"
	"math/rand"
	"path/filepath"
)

type request struct {
	Goal        string `json:"goal"`
	Constraints string `json:"constraints"`
}
type reading struct {
	request
	Reference []task `json:"reference"`
	A         []task `json:"a"`
	B         []task `json:"b"`
}

func anonymize(in []task) []task {
	ids := map[string]string{}
	out := make([]task, len(in))
	for i, t := range in {
		ids[t.ID] = fmt.Sprintf("n%d", i+1)
		t.ID = ids[t.ID]
		var deps []string
		for _, p := range t.Depends {
			deps = append(deps, ids[p])
		}
		t.Depends = deps
		out[i] = t
	}
	return out
}
func blind(dir string, rows []planCase) []bool {
	rng := rand.New(rand.NewSource(2986))
	slots := rng.Perm(len(rows))
	var prompts []request
	var comparison []reading
	var first []bool
	for i, row := range rows {
		r := request{row.Goal, row.Constraints}
		prompts = append(prompts, r)
		a, b := anonymize(row.Student), anonymize(row.Baseline)
		if slots[i] >= len(rows)/2 {
			a, b = b, a
		}
		first = append(first, slots[i] < len(rows)/2)
		comparison = append(comparison, reading{r, row.Reference, a, b})
	}
	if dir != "" {
		save(filepath.Join(dir, "requests.json"), prompts)
		save(filepath.Join(dir, "reading.json"), comparison)
	}
	return first
}
