//go:build !google3

package main

import (
	"encoding/json"
	"os"
	"reflect"
	"testing"
)

func TestRuntimeDialogue(t *testing.T) {
	got, err := exercise(t.Context(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile("trace.json")
	if err != nil {
		t.Fatal(err)
	}
	var want report
	if err := json.Unmarshal(data, &want); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) || got.Changes == 0 || got.Questions != got.Windows {
		t.Fatal(got)
	}
}
