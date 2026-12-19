package corpus

import (
	"math/rand"
	"reflect"
	"regexp"
	"strings"
	"testing"
)

func TestGenerate(t *testing.T) {
	const n = 10000
	examples := Generate(12, n)
	if len(examples) != n || !reflect.DeepEqual(examples[:128], Generate(12, 128)) || reflect.DeepEqual(examples[:128], Generate(31, 128)) || len(Generate(12, 0)) != 0 {
		t.Fatal("generator length or seed contract")
	}
	counts := map[string]int{}
	labels := map[string]Example{}
	for _, e := range examples {
		counts[e.Op]++
		if prev, ok := labels[e.Text]; ok && e != prev {
			t.Fatalf("conflicting examples %+v and %+v", prev, e)
		}
		labels[e.Text] = e
	}
	if len(counts) != 15 || counts["unknown"] < n*18/100 || counts["unknown"] > n/4 || len(labels) < n*7/10 {
		t.Fatalf("%d distinct transcripts, op counts %v", len(labels), counts)
	}
	t.Logf("%d distinct transcripts, op counts %v", len(labels), counts)
}

func TestEveryTemplate(t *testing.T) {
	r := rand.New(rand.NewSource(78))
	plain := regexp.MustCompile("^[a-z]+('s)?( [a-z]+('s)?)*$")
	seen := map[string]bool{}
	for _, f := range families {
		for _, form := range f.patterns {
			if seen[form] {
				t.Fatalf("duplicate %s", form)
			}
			seen[form] = true
			for j := 0; j < 30; j++ {
				e := render(r, f.op, form)
				if !plain.MatchString(e.Text) {
					t.Fatalf("invalid transcript %+v", e)
				}
				// Check copy targets after stripping possessive suffixes as in training.
				available := " " + strings.ReplaceAll(e.Text, "'s", "") + " "
				for _, slot := range []string{e.Subject, e.Object, e.Extra, e.Time} {
					if slot == "" {
						continue
					}
					needle := " " + slot + " "
					if strings.Count(available, needle) != 1 {
						t.Fatalf("missing or ambiguous span %q in %+v", slot, e)
					}
					available = strings.Replace(available, needle, " _ ", 1)
				}
				valid := false
				switch e.Op {
				case "locate", "relation", "give", "plan":
					valid = e.Subject != "" && e.Object != "" && e.Extra != ""
				case "has":
					valid = e.Subject != "" && e.Object != "" && e.Extra == ""
				case "who":
					valid = e.Subject != "" && e.Object == ""
				case "where", "what", "history", "forget":
					valid = e.Subject != "" && e.Object == "" && e.Extra == ""
				case "why":
					valid = e.Object == "" && e.Extra == ""
				case "confirm", "deny", "undo", "unknown":
					valid = e.Subject == "" && e.Object == "" && e.Extra == "" && e.Time == ""
				}
				if !valid {
					t.Fatalf("bad shape %+v", e)
				}
			}
		}
	}
	if len(seen) < 200 {
		t.Fatalf("only %d forms", len(seen))
	}
	t.Logf("%d forms", len(seen))
}

func TestRoleOrder(t *testing.T) {
	r := rand.New(rand.NewSource(9))
	e := render(r, "relation", "Sn is On's Ek")
	if !strings.Contains(e.Text, e.Subject+" is "+e.Object+"'s "+e.Extra) {
		t.Fatal(e)
	}
	e = render(r, "give", "Si Dg Dn no En the Ox")
	if e.Subject != "i" || !strings.Contains(e.Text, " no "+e.Extra+" the "+e.Object) {
		t.Fatal(e)
	}
	e = render(r, "locate", "my Sx is Ep the Db sorry the Ob")
	if !strings.Contains(e.Text, "my "+e.Subject+" is "+e.Extra+" the ") || !strings.HasSuffix(e.Text, " sorry the "+e.Object) {
		t.Fatal(e)
	}
}
