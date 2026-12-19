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

func TestSelectiveInvitations(t *testing.T) {
	got, err := compare(t.Context(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile("invitations.json")
	if err != nil {
		t.Fatal(err)
	}
	var want []gatedReport
	if err := json.Unmarshal(data, &want); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatal("invitation replay changed")
	}
	always, cached := got[1], got[2]
	if always.Searches != cached.Searches || cached.Calls >= always.Calls || always.Matches != cached.Matches {
		t.Fatal("cache changed coverage or failed to save calls")
	}
	for i, x := range always.Trace {
		y := cached.Trace[i]
		if !x.Call || x.Tick != y.Tick || x.Peer != y.Peer {
			t.Fatal(x, y)
		}
	}
	for _, v := range got[3:] {
		if v.Calls == 0 || v.Calls >= cached.Calls {
			t.Fatal("gate never switched", v.Strategy)
		}
	}
}
