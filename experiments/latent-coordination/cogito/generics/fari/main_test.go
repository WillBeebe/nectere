package main

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/WillBeebe/fari/wire/fari4"
	"github.com/WillBeebe/fari/wire/fari4/interp"
	"github.com/WillBeebe/fari/wire/fari4/spec"
)

func TestConcreteBindings(t *testing.T) {
	m, err := checked()
	if err != nil {
		t.Fatal(err)
	}
	if err := fari4.VerifyModule(m); err != nil {
		t.Fatal(err)
	}
	k, r, v := word(9), word(40000), word(65535)
	node, err := call(m, "next_node", k, r, k, r, v)
	if err != nil || node.Variant != "Some" || len(node.Elems) != 1 || !bytes.Equal(node.Elems[0].Bytes, v.Bytes) {
		t.Fatalf("node = %v, %v", node, err)
	}
	for _, flag := range []bool{false, true} {
		val := interp.BoolVal(flag)
		yes, err := call(m, "read_flag", k, r, k, r, val)
		if err != nil || yes.Variant != "Some" || len(yes.Elems) != 1 || yes.Elems[0].Kind != interp.ValBool || yes.Elems[0].Bool != flag {
			t.Fatalf("flag = %v, %v", yes, err)
		}
		no, err := call(m, "read_flag", k, r, k, word(40001), val)
		if err != nil || no.Variant != "None" {
			t.Fatalf("wrong relation = %v, %v", no, err)
		}
	}
	t.Log("rechecked both concrete bindings, including Some(false) vs None")
}

func TestRejectIllTypedSource(t *testing.T) {
	for _, bad := range []struct{ name, from, to string }{
		{"opaque_domain", "follow::<NodeId, NodeId>(key, requested", "follow::<NodeId, NodeId>(requested, key"},
		{"wrong_output", "target: Bool) -> Option<Bool>", "target: Bool) -> Option<NodeId>"},
		{"wrong_binding", "follow::<FeatureId, Bool>", "follow::<NodeId, Bool>"},
	} {
		t.Run(bad.name, func(t *testing.T) {
			if bytes.Count(source, []byte(bad.from)) != 1 {
				t.Fatal("stale negative test")
			}
			rejected := bytes.Replace(source, []byte(bad.from), []byte(bad.to), 1)
			if err := fari4.Check(rejected); err == nil || !strings.Contains(err.Error(), string(spec.ErrType)) {
				t.Fatalf("expected a type rejection, got %v", err)
			} else {
				t.Log(err)
			}
		})
	}
}

func TestGrid(t *testing.T) {
	m, err := checked()
	if err != nil {
		t.Fatal(err)
	}
	ids := []uint16{0, 1, 256, 65535}
	total, hits := 0, 0
	for _, key := range ids {
		for _, rel := range ids {
			for _, source := range ids {
				for _, relation := range ids {
					for _, target := range ids {
						row := []uint16{key, rel, source, relation, target}
						b, err := json.Marshal(row)
						if err != nil {
							t.Fatal(err)
						}
						got, err := selectRow(m, b)
						if err != nil {
							t.Fatal(err)
						}
						match := key == source && rel == relation
						if (got != nil) != match || (match && *got != target) {
							t.Fatalf("row %v, returned %v", row, got)
						}
						total++
						if match {
							hits++
						}
					}
				}
			}
		}
	}
	t.Logf("five-slot grid %d matches and %d rejections", hits, total-hits)
}

func TestTranscript(t *testing.T) {
	data, err := os.ReadFile("cases.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	expected, err := os.ReadFile("expected.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	var got bytes.Buffer
	if err := run(bytes.NewReader(data), &got); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.Bytes(), expected) {
		t.Fatalf("got %s want %s", got.Bytes(), expected)
	}
}

func TestInvalidInput(t *testing.T) {
	m, err := checked()
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"", "null", "[]", "[1]", "[1,2,3]", "[1,2,1,2]", "[1,2,1,2,3,4]",
		"[1,2,1,2,null]", "[1,2,1,2,-1]", "[1,2,1,2,65536]", "[1.0,2]", "[true,3]", "[1,2] [1,2]"} {
		if _, err := selectRow(m, []byte(s)); err == nil {
			t.Fatalf("accepted %q", s)
		}
	}
}
