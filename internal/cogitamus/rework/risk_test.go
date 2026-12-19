package rework

import (
	"crypto/sha256"
	"fmt"
	"os"
	"strings"
	"testing"
)

func TestFariPolicy(t *testing.T) {
	for _, tc := range []struct {
		risk uint64
		want string
	}{{0, "normal"}, {799, "normal"}, {800, "check"}, {10000, "check"}} {
		if got, err := Gate(GateInput{Risk: tc.risk}); got != tc.want || err != nil {
			t.Fatal(tc, got, err)
		}
	}
	source, err := os.ReadFile("policy.fari")
	if err != nil {
		t.Fatal(err)
	}
	compiled, err := os.ReadFile("policy_gen.go")
	if err != nil || !strings.Contains(string(compiled), fmt.Sprintf("%x", sha256.Sum256(source))) {
		t.Fatal("regenerate Fari gate")
	}
	if frozen.Revisions != 8 || frozen.Samples != 100 {
		t.Fatal("unexpected training set")
	}
	if p, f := Predict("Other requests"); p != 0 || f {
		t.Fatal("opened unrelated task")
	}
}
