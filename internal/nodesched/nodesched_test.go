package nodesched

import (
	"strings"
	"testing"
)

func TestParseNodeSelectorAndMatch(t *testing.T) {
	labels := map[string]string{
		"nectere.io/git-ref":   "true",
		"nectere.io/size":      "large",
		"nectere.io/cpu-cores": "48",
		"owner":                "alice",
		"env":                  "sandbox",
	}
	cases := []struct {
		sel  string
		want bool
	}{
		{"", true},
		{"nectere.io/git-ref=true", true},
		{"nectere.io/git-ref==true", true},
		{"nectere.io/git-ref!=true", false},
		{"nectere.io/size in (medium,large)", true},
		{"nectere.io/size in (small)", false},
		{"nectere.io/size notin (small, medium)", true},
		{"owner", true},
		{"!owner", false},
		{"!gpu", true},
		{"gpu", false},
		{"nectere.io/cpu-cores>32", true},
		{"nectere.io/cpu-cores<32", false},
		{"missing>1", false},
		{"owner=alice,nectere.io/size in (medium,large),!gpu", true},
		{"owner=alice,env=prod", false},
		{"missing!=x", true}, // k8s semantics: absent key satisfies !=
		{"missing notin (x)", true},
	}
	for _, c := range cases {
		s, err := ParseNodeSelector(c.sel)
		if err != nil {
			t.Fatalf("ParseNodeSelector(%q) error: %v", c.sel, err)
		}
		if got := s.Matches(labels); got != c.want {
			t.Errorf("selector %q matches=%v want %v", c.sel, got, c.want)
		}
	}
}

func TestParseNodeSelectorErrors(t *testing.T) {
	bad := []string{
		"k in (a,b",
		"k in ()",
		"=v",
		"k>abc",
		"bad key=v",
		"k=" + strings.Repeat("v", 100),
	}
	for _, sel := range bad {
		if _, err := ParseNodeSelector(sel); err == nil {
			t.Errorf("ParseNodeSelector(%q) expected error", sel)
		}
	}
	var many []string
	for i := 0; i < 40; i++ {
		many = append(many, "k"+strings.Repeat("x", i%5)+string(rune('a'+i%26)))
	}
	if _, err := ParseNodeSelector(strings.Join(many, ",")); err == nil {
		t.Error("expected term-count limit error")
	}
}

func TestParseNodeLabelsRejectsSystemPrefix(t *testing.T) {
	if _, err := ParseNodeLabels("nectere.io/git-ref=true"); err == nil {
		t.Fatal("expected self labels to reject reserved nectere.io/ prefix")
	}
	got, err := ParseNodeLabels("owner=alice, env=sandbox")
	if err != nil || got["owner"] != "alice" || got["env"] != "sandbox" {
		t.Fatalf("ParseNodeLabels = %v, %v", got, err)
	}
}

func TestTaintsAndTolerations(t *testing.T) {
	taints, err := ParseNodeTaints("dedicated=alice:NoSchedule,ephemeral:PreferNoSchedule")
	if err != nil || len(taints) != 2 {
		t.Fatalf("ParseNodeTaints = %v, %v", taints, err)
	}
	if taints[0].Key != "dedicated" || taints[0].Value != "alice" || taints[0].Effect != TaintEffectNoSchedule {
		t.Fatalf("taint[0] = %+v", taints[0])
	}
	if _, err := ParseNodeTaints("x=y:Evict"); err == nil {
		t.Fatal("expected unknown effect error")
	}
	cases := []struct {
		tols string
		idx  int
		want bool
	}{
		{"", 0, false},
		{"dedicated=alice:NoSchedule", 0, true},
		{"dedicated=bob:NoSchedule", 0, false},
		{"dedicated:NoSchedule", 0, true},
		{"dedicated", 0, true},
		{"dedicated=alice:PreferNoSchedule", 0, false},
		{"*", 0, true},
		{"*", 1, true},
		{"ephemeral", 1, true},
	}
	for _, c := range cases {
		tols, err := ParseNodeTolerations(c.tols)
		if err != nil {
			t.Fatalf("ParseNodeTolerations(%q): %v", c.tols, err)
		}
		if got := TaintTolerated(taints[c.idx], tols); got != c.want {
			t.Errorf("tolerations %q vs %s = %v want %v", c.tols, taints[c.idx], got, c.want)
		}
	}
}

func TestValidatePlacement(t *testing.T) {
	if err := ValidatePlacement("owner=alice", "nectere.io/size=large", "dedicated=alice:NoSchedule"); err != nil {
		t.Fatalf("valid placement rejected: %v", err)
	}
	if err := ValidatePlacement("k in (", "", ""); err == nil {
		t.Fatal("expected selector error")
	}
	if err := ValidatePlacement("", "", "x=y:Bogus"); err == nil {
		t.Fatal("expected toleration error")
	}
}
