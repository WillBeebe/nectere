package main

import (
	"crypto/sha256"
	"fmt"
	"testing"
	"testing/fstest"
)

func TestRegister(t *testing.T) {
	const head = "## Protocol register\n"
	const row = "| [Trial](PROTOCOL.md) | Study | [Evidence](result.json) |\n"
	files := fstest.MapFS{
		register: {Data: []byte(head + row)}, "PROTOCOL.md": {}, "result.json": {}, studies + "/transfer/strategy.hpp": {},
	}
	entries, err := registry(files)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := pins(files, entries); err != nil {
		t.Fatal(err)
	}
	files["other/PROTOCOL.md"] = &fstest.MapFile{}
	if _, _, err := pins(files, entries); err == nil {
		t.Fatal("unregistered trial accepted")
	}
	for _, bad := range []string{row + row, "| [Trial](PROTOCOL.md) | Promote | [Evidence](result.json) |", "| [Trial](PROTOCOL.md) | Hold | [Evidence](missing.json) |"} {
		files[register].Data = []byte(head + bad)
		if _, err := registry(files); err == nil {
			t.Fatal("invalid register accepted")
		}
	}
}

func TestLegacyPins(t *testing.T) {
	name := "generations/locked.sha256"
	files := fstest.MapFS{name: {}, "generations/tests/data": {Data: []byte("trial")}}
	files[name].Data = fmt.Appendf(nil, "%x  data\n", sha256.Sum256([]byte("trial")))
	if n, err := history(files, name); n != 1 || err != nil {
		t.Fatalf("%d: %v", n, err)
	}
	files["generations/tests/data"].Data = []byte("changed")
	if _, err := history(files, name); err == nil {
		t.Fatal("changed trial accepted")
	}
}
