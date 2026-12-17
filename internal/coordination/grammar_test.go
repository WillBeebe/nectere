package coordination

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"slices"
	"strings"
	"testing"
)

func TestVocabulary(t *testing.T) {
	if len(opIndex) != len(operations) || len(fieldIndex) != len(fields) || len(fields)+int(firstField) > 256 || len(operations) > 255 {
		t.Fatal("duplicate or out of range wire codes")
	}
	for i, name := range operations {
		op, ok := Lookup(name)
		if !ok || int(op) != i+1 || op.String() != name {
			t.Fatalf("invalid vocabulary entry %d %q", i, name)
		}
		raw := []byte(`{"nectere_op":"` + name + `"}`)
		tokens := roundTrip(t, raw)
		if !slices.Equal(tokens, []uint16{uint16(op), 0x0100}) {
			t.Errorf("%s spelling = %v", name, tokens)
		}
	}
	if vocabulary != "f8fe322a812725d9a48f9a15803f5bc3456c8738a07a75446e6479cb57c45483" {
		t.Fatalf("v1 wire vocabulary changed: %s", vocabulary)
	}
}

func roundTrip(t *testing.T, payload []byte) []uint16 {
	t.Helper()
	tokens, err := Encode(payload)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := Decode(tokens)
	if err != nil || !bytes.Equal(decoded, payload) {
		t.Fatalf("round trip: %v, got %q want %q", err, decoded[:min(len(decoded), 120)], payload[:min(len(payload), 120)])
	}
	return tokens
}

func TestExactSpelling(t *testing.T) {
	for _, payload := range []string{
		`{"msg_id":"abc","nectere_op":"work_report","generation":18446744073709551615,"swarm_id":"s","content":"こんにちは\u003c\u0026\n\u2028\uD83D\uDD25","dissent":false}`,
		`{"nectere_op":"swarm_rpc","payload":{"empty":[],"object":{},"nectere_op":"map-key","a\u002fb":null,"":true,"x":[-0,0,0.0,-1e-5,1.230E+200,99999999999999999999,18446744073709551615]}}`,
		`{"nectere_op":"task_dispatch_batch","batch_ops":[{"nectere_op":"task_dispatch","purpose":"one"},{"task_id":"two","nectere_op":"task_dispatch"}]}`,
		`{"nectere_op":"fari_response","response":{"tokens":[0,1,9,10,11,63,64,65535],"active":true,"ok":false,"code":"a\\b\"c"}}`,
		`{"nectere_op":"fari_wake","count":` + strings.Repeat("1", 150) + `}`,
	} {
		roundTrip(t, []byte(payload))
	}
	raw, err := json.Marshal(map[string]any{"nectere_op": "artifact_chunk", "chunk": map[string]any{"data_b64": base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0, 9, 255, 123, 34}, 8192))}})
	if err != nil {
		t.Fatal(err)
	}
	if got := len(roundTrip(t, raw)) * 2; got > 41000 {
		t.Fatalf("40960 byte chunk encoded as %d bytes", got)
	}
}

func TestRejectInvalidGrammar(t *testing.T) {
	for _, bad := range []string{
		"", "null", "{}", "[]", "{", `{"op":"board_post"}`,
		`{"nectere_op":"board_post"}{}`,
		`{"nectere_op":"board_post" }`,
		`{"nectere_op":null}`, `{"nectere_op":0}`, `{"nectere_op":"unknown"}`, `{"nectere_op":"WORK_REPORT"}`,
		`{"nectere_op":"board_post","nectere_op":"task_dispatch"}`,
		`{"nectere_op":"board_post","Nectere_Op":"task_dispatch"}`,
		`{"nectere_op":"board_post","\u006eectere_op":"task_dispatch"}`,
		`{"nectere_op":"board_post","Msg_id":"a"}`,
		`{"nectere_op":"board_post","generation":18446744073709551616}`,
		`{"nectere_op":"board_post","generation":-1}`,
		`{"nectere_op":"task_dispatch","swarm_id":1}`,
		`{"nectere_op":"task_dispatch_batch","batch_ops":[null]}`,
		`{"nectere_op":"task_dispatch_batch","batch_ops":[{"nectere_op":"unknown"}]}`,
		`{"nectere_op":"swarm_rpc","payload":{"a":1,"\u0061":2}}`,
		`{"nectere_op":"work_report","content":"` + "\xff" + `"}`,
		`{"nectere_op":"work_report","payload":` + strings.Repeat("[", maxDepth) + "0" + strings.Repeat("]", maxDepth) + "}",
		`{"nectere_op":"work_report","content":"` + strings.Repeat("x", MaxPayloadBytes) + `"}`,
	} {
		if _, err := Encode([]byte(bad)); err == nil {
			t.Errorf("accepted %.100q", bad)
		}
	}
	for _, bad := range [][]uint16{
		nil, {0}, {1}, {0xffff, 0x0100}, {1, 0x0100, 0}, {1, 0x0101, 0}, {1, 0x0102, 0xff00},
		{1, 0x0103, 0x0600, 0x0001}, // bad padding
		{1, 0x0103, 0x0680, 0x0000}, // nonminimal length
		{1, 0x01ff, 0x0100},         // unknown field
	} {
		if _, err := Decode(bad); err == nil {
			t.Errorf("accepted %x", bad)
		}
	}
}
