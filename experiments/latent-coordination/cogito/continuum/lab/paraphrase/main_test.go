package main

import (
	"encoding/json"
	"os"
	"reflect"
	"testing"
)

// Replay the actual persisted interpreter replies in the original order.
// No network, audio engine, GPU or teacher is needed in CI.
func TestRecordedPanels(t *testing.T) {
	for _, tc := range []struct {
		panel, audio, tape, report string
		modes                      []string
	}{
		{"blind", "audio", "consults", "initial", []string{"base", "small", "hybrid"}},
		{"replication", "replication-audio", "replication-consults", "replication", []string{"base", "small", "hybrid"}},
		{"transfer", "transfer-audio", "transfer-consults", "transfer", []string{"base", "small", "fallback", "hybrid"}},
	} {
		t.Run(tc.panel, func(t *testing.T) {
			data, err := os.ReadFile(tc.report + ".json")
			if err != nil {
				t.Fatal(err)
			}
			var want report
			if err = json.Unmarshal(data, &want); err != nil {
				t.Fatal(err)
			}
			reader := &tape{calls: read[call]("testdata/" + tc.tape + ".jsonl")}
			got := compare(read[turn]("testdata/"+tc.panel+".jsonl"), read[turn]("testdata/"+tc.audio+".jsonl"), reader, tc.modes, tc.panel, false)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("got %+v, want %+v", got, want)
			}
		})
	}
}
