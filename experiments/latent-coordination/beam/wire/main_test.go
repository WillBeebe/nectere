package main

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func fixture() string {
	rows := make([][]float64, voices)
	for i := range rows {
		rows[i] = make([]float64, fields)
		rows[i][i] = 1
	}
	raw, _ := json.Marshal(rows)
	return fmt.Sprintf(`{"inputs":[%s,%s],"picks":[2,0],"targets":[2,1]}`, raw, raw)
}

func TestSignedSelection(t *testing.T) {
	raw := strings.ReplaceAll(fixture(), "[1,", "[1.0,")
	got, err := check(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if got.Samples != 2 || got.Verified != 8 || got.Correct != 1 || got.Accuracy != .5 || got.Example.Pick != 2 {
		t.Fatalf("wire/accuracy mismatch: %+v", got)
	}
	for i, msg := range got.Example.Transcript[:3] {
		if msg.Kind != "say" || msg.Voice != i || len(msg.Tokens) != 32 || msg.Tokens[i] != 101 || msg.Tokens[(i+1)%3] != 100 {
			t.Fatalf("unexpected say %+v", msg)
		}
	}
	reply := got.Example.Transcript[3]
	if reply.Kind != "refer" || reply.Voice != 2 || reply.ReplyTo != 3 || reply.Tokens[0] != 202 {
		t.Fatalf("unexpected selection %+v", reply)
	}
	// Flipping a label must change only scoring, leaving the conversation intact.
	other, err := check(strings.NewReader(strings.Replace(raw, `"targets":[2,1]`, `"targets":[0,1]`, 1)))
	if err != nil || other.Correct != 0 || other.Verified != 8 || !reflect.DeepEqual(other.Example.Transcript, got.Example.Transcript) {
		t.Fatalf("label influenced exchange: %+v %v", other, err)
	}
}

func TestBadData(t *testing.T) {
	raw := fixture()
	for _, bad := range []string{
		"{}", raw + "{}",
		strings.Replace(raw, "[1,", "[2,", 1),
		strings.Replace(raw, "[1,", "[0.2,", 1),
		strings.Replace(raw, "[1,", "[null,", 1),
		strings.Replace(raw, "[1,", "[", 1),
		strings.Replace(raw, `"picks":[2,0]`, `"picks":[3,0]`, 1),
		strings.Replace(raw, `"targets":[2,1]`, `"targets":[null,1]`, 1),
		strings.Replace(raw, `"targets":[2,1]`, `"targets":[2]`, 1),
	} {
		if _, err := check(strings.NewReader(bad)); err == nil {
			t.Fatal("accepted invalid data")
		}
	}
}
