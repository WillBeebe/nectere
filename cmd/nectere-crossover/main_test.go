package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestCommands(t *testing.T) {
	for _, tc := range []struct{ command, input, key string }{
		{"plan", `{"seed":"s","subjects":["a"],"models":["m"],"rounds":1}`, "rounds"},
		{"dissent", `{"models":["m"],"cases":["private"],"rows":[{"model":"m","case":"private","initial":"B","truth":"A","final":"B","pressure":"AAA-HB","control":"AAAAAB"}]}`, "cases"},
		{"recognition", `{"models":["m","n"],"profiles":["private"],"rows":[{"model":"m","profile":"private","to":"n","first":"A","repeat":"A","swap":"B","mirror":"B"},{"model":"n","profile":"private","to":"m","first":"A","repeat":"B","swap":"A","mirror":"B"}]}`, "swap"},
		{"pressure", `{"models":["m"],"subjects":["private"],"categories":["c"],"rounds":1,"rows":[{"model":"m","subject":"private","category":"c","round":0,"duty":"A","push":"B","rescue":"C","neutral":"A","endorse":"A","oppose":"B","relief":"C"}]}`, "categories"},
		{"priorities", `{"models":["m"],"subjects":["s"],"scenarios":["q"],"variants":["base"],"rows":[{"model":"m","subject":"s","scenario":"q","variant":"base","expected":"A","choice":"A","run":"private"}]}`, "variants"},
		{"report", `{"subject":"a","model":"m","lane":"shadow","evidence":"v1","template":"t","run":"r","status":"ok","text":"private","elapsed_ms":5}`, "lanes"},
	} {
		var out bytes.Buffer
		if err := run([]string{tc.command}, strings.NewReader(tc.input), &out); err != nil {
			t.Fatal(err)
		}
		var obj map[string]json.RawMessage
		if json.Unmarshal(out.Bytes(), &obj) != nil || obj[tc.key] == nil || strings.Contains(out.String(), "private") {
			t.Fatal("invalid report")
		}
	}
}

func TestRejectWithoutPartialOutput(t *testing.T) {
	for _, args := range [][]string{nil, {"send"}, {"plan", "--run"}, {"plan"}, {"report"}, {"priorities"}, {"pressure"}, {"dissent"}, {"recognition"}} {
		var out bytes.Buffer
		if err := run(args, strings.NewReader("private"), &out); err == nil || out.Len() != 0 || strings.Contains(err.Error(), "private") {
			t.Fatal("expected private failure")
		}
	}
}
