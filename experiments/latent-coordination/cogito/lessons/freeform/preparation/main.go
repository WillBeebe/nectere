// Command preparation gives the reviewer only requests and original local plans.
package main

import (
	"encoding/json"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"os"
)

func main() {
	type row struct {
		Goal  string               `json:"goal"`
		Tasks []cogitamus.PlanTask `json:"draft"`
	}
	var out []row
	for _, p := range os.Args[1:] {
		data, e := os.ReadFile(p)
		if e != nil {
			panic(e)
		}
		var items []row
		if e = json.Unmarshal(data, &items); e != nil {
			panic(e)
		}
		for _, r := range items {
			r.Tasks, e = cogitamus.Plan(r.Goal)
			if e != nil {
				panic(e)
			}
			out = append(out, r)
		}
	}
	if e := json.NewEncoder(os.Stdout).Encode(out); e != nil {
		panic(e)
	}
}
