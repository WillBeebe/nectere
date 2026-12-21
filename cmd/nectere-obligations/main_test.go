//go:build darwin || linux

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/obligations"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/obligation"
)

func TestStoreToAdmission(t *testing.T) {
	task := `{"name":"compare","purpose":"compare outcomes","acceptance_criteria":"two blinded results"}`
	call := func(input string, args ...string) report {
		t.Helper()
		var buf bytes.Buffer
		if err := run(args, strings.NewReader(input), &buf); err != nil {
			t.Fatal(err)
		}
		var r report
		if err := json.Unmarshal(buf.Bytes(), &r); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(buf.String(), "blinded") {
			t.Fatal("task contents in report")
		}
		return r
	}
	terms := call(task, "terms", "-swarm", "s").Terms
	spec := obligation.Spec{Nonce: nex.Hash("nonce"), Policy: nex.Hash("policy")}
	var signer nex.Identity
	for i := range 2 {
		k, err := nex.NewIdentity()
		if err != nil {
			t.Fatal(err)
		}
		pub, err := k.Public()
		if err != nil {
			t.Fatal(err)
		}
		spec.Members = append(spec.Members, pub)
		if i == 0 {
			signer = k
		} else {
			spec.Referee = pub.ID()
		}
	}
	dir := t.TempDir()
	store, err := obligation.Open(dir, spec)
	if err != nil {
		t.Fatal(err)
	}
	e, err := store.Append("", signer, obligation.Action{Kind: obligation.Originate, Terms: terms, Priority: 8})
	if err != nil {
		t.Fatal(err)
	}
	trust := filepath.Join(t.TempDir(), "trust.json")
	out := filepath.Join(t.TempDir(), "manifest.json")
	worker := nex.Hash("public id")
	pin := func(head string) {
		t.Helper()
		b, err := json.Marshal(map[string]any{"spec": spec, "head": head, "bindings": []obligations.Binding{{Swarm: "s", Member: spec.Members[0].ID(), Worker: worker}}})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(trust, b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	build := []string{"build", "-store", dir, "-trust", trust, "-out", out}
	pin(nex.Hash("stale"))
	if err := run(build, nil, new(bytes.Buffer)); !errors.Is(err, obligation.ErrStale) {
		t.Fatalf("stale trust accepted: %v", err)
	}
	pin(e.ID())
	result := call("", build...)
	if err := run(build, nil, new(bytes.Buffer)); !errors.Is(err, os.ErrExist) {
		t.Fatalf("overwrote snapshot: %v", err)
	}
	t.Setenv(obligations.PathEnv, out)
	t.Setenv(obligations.PinEnv, result.SHA256)
	if v := call("", "verify"); v.Head != e.ID() || v.Bindings != 1 || v.Entries != 1 {
		t.Fatal(v)
	}
	check := []string{"check", "-swarm", "s", "-worker", worker}
	if r := call(task, check...); r.Eligible == nil || !*r.Eligible || r.Terms != terms {
		t.Fatal(r)
	}
	if r := call(strings.Replace(task, "two", "three", 1), check...); r.Eligible == nil || *r.Eligible || r.Reason == "" {
		t.Fatal(r)
	}
	check[2] = "other"
	if err := run(check, strings.NewReader(task), new(bytes.Buffer)); err == nil {
		t.Fatal("unprotected swarm reported as authorized")
	}
}

func TestVersionWithoutPolicy(t *testing.T) {
	t.Setenv(obligations.PathEnv, "unavailable")
	var out bytes.Buffer
	if err := run([]string{"--version"}, nil, &out); err != nil || !strings.HasPrefix(out.String(), "nectere-obligations ") {
		t.Fatal(out.String(), err)
	}
}
