package main

import (
	"encoding/json"
	"os"
	"reflect"
	"testing"

	"github.com/WillBeebe/nectere/v2/cogitamus/lookahead"
)

func load(t *testing.T, file string, dst any) {
	t.Helper()
	b, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(b, dst); err != nil {
		t.Fatal(err)
	}
}

func TestFrozenSearch(t *testing.T) {
	var model, one lookahead.Network
	load(t, "future.json", &model)
	load(t, "one.json", &one)
	var study struct {
		Graph    struct{ Splits map[string]map[int]stats }
		Adaptive map[int][]segment
	}
	load(t, "results.json", &study)
	for _, split := range splits {
		t.Run(split, func(t *testing.T) {
			result := evaluate(split, arms(&model, &one))
			if !reflect.DeepEqual(result, study.Graph.Splits[split]) {
				t.Fatal("changed search outcomes")
			}
		})
	}
	if !reflect.DeepEqual(adapt(&model), study.Adaptive) {
		t.Fatal("selector replay changed")
	}
}
