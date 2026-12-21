package timingapi

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestTimingInputSeparatesAuthorityAndMedia(t *testing.T) {
	for _, raw := range []string{
		`{"kind":"finish","hold_if_yes":"review"}`,
		`{"kind":"caption","text":"yes","revision":1,"partial":null}`,
		`{"kind":"caption","text":"seventeen letters","revision":2}`,
		`{"kind":"caption","text":"x","revision":1,"slot":0}`,
		`{"kind":"cancel","kind":"finish"}`,
		`{"kind":"cancel","Kind":"finish"}`,
		`{"kind":"finish"} {"kind":"cancel"}`,
		`{"kind":"audio","slot":0,"data":"AA=="}`,
		`{"kind":"video","slot":2,"data":""}`,
		`{"kind":"still","data":[0,1]}`,
		`{"kind":"open","hold_if_yes":"review"}`,
		`{"kind":"finish","continuation":"token"}`,
	} {
		if _, err := Parse([]byte(raw), true); err == nil {
			t.Errorf("accepted file input %s", raw)
		}
	}
	one := 1
	raw, err := json.Marshal(Step{Kind: "audio", Slot: &one, Data: bytes.Repeat([]byte{32}, 640)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Parse(raw, false); err == nil {
		t.Fatal("server accepted media without a continuation")
	}
	input, err := Parse(raw, true)
	if err != nil || len(input.Data) != 640 || *input.Slot != 1 {
		t.Fatalf("failed file roundtrip %v", err)
	}
	input.Continuation = "server-token"
	raw, err = json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	step, err := Parse(raw, false)
	if err != nil || step.Continuation != "server-token" || !bytes.Equal(input.Data, step.Data) {
		t.Fatalf("failed server roundtrip %v", err)
	}
}
