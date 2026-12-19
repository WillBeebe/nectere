package corpus

import (
	"math/rand"
	"slices"
	"strings"
	"testing"
)

func TestRich(t *testing.T) {
	const n = 20000
	stream := Rich(71, n)
	if len(stream) != n || !slices.Equal(stream[:129], Rich(71, 129)) || slices.Equal(stream[:129], Rich(33, 129)) || len(Rich(71, 0)) != 0 {
		t.Fatal("seed or stream length")
	}
	prior := Generate(71, n*11/20)
	unique := map[string]Example{}
	unknown, timed := 0, 0
	for i, e := range stream {
		if len(prior) > 0 && e == prior[0] {
			prior = prior[1:]
		}
		if (i+1)%20 == 0 && len(prior) != (n-i-1)*11/20 {
			t.Fatal("original stream was changed or dropped")
		}
		if e.Op == "unknown" {
			unknown++
		}
		if e.Time != "" {
			timed++
		}
		if prev, ok := unique[e.Text]; ok && prev != e {
			t.Fatalf("conflicting labels %+v and %+v", prev, e)
		}
		unique[e.Text] = e
	}
	if unknown < n/6 || unknown > n/3 || timed < n/20 {
		t.Fatal("unexpected unknown or time coverage", unknown, timed)
	}
	t.Logf("%d rows, %d distinct texts, %d unknown, %d with explicit time", len(stream), len(unique), unknown, timed)
}

func TestRichForms(t *testing.T) {
	r := rand.New(rand.NewSource(424))
	forms := map[string]bool{}
	articles := map[string]bool{}
	for _, f := range richFamilies {
		for _, form := range f.patterns {
			if forms[form] {
				t.Fatal("duplicate", form)
			}
			forms[form] = true
			for range 32 {
				e := richTurn(r, f.op, form)
				text := " " + strings.ReplaceAll(e.Text, "'s", " 's") + " "
				if strings.Count(text, " ") > 33 || strings.ToLower(e.Text) != e.Text {
					t.Fatalf("bad transcript %+v", e)
				}
				for _, slot := range []string{e.Subject, e.Object, e.Extra, e.Time} {
					if slot == "" {
						continue
					}
					needle := " " + slot + " "
					if strings.Count(text, needle) != 1 {
						t.Fatalf("ambiguous or overlapping copy %q %+v", slot, e)
					}
					text = strings.Replace(text, needle, " _ ", 1)
				}
				switch e.Op {
				case "unknown":
					if e != (Example{Text: e.Text, Op: "unknown"}) {
						t.Fatalf("unsafe %v", e)
					}
				case "locate", "relation", "give", "plan":
					if e.Subject == "" || e.Object == "" || e.Extra == "" {
						t.Fatalf("bad frame %v", e)
					}
				case "has":
					if e.Subject == "" || e.Object == "" || e.Extra != "" {
						t.Fatalf("bad holder %v", e)
					}
				case "where", "history", "what", "who":
					if e.Subject == "" || e.Object != "" {
						t.Fatalf("bad question %v", e)
					}
				}
				if strings.Contains(form, " a Sx") {
					article := "a"
					if strings.Contains("aeiou", e.Subject[:1]) {
						article = "an"
					}
					if !strings.Contains(e.Text, " "+article+" "+e.Subject) {
						t.Fatal(e)
					}
					articles[article] = true
				}
			}
		}
	}
	if len(forms) < 200 || len(articles) != 2 {
		t.Fatal("missing forms or articles", len(forms), articles)
	}
	t.Logf("%d additional templates", len(forms))
}

func TestRichRevisions(t *testing.T) {
	r := rand.New(rand.NewSource(44))
	for range 100 {
		e := richTurn(r, "locate", "my Ss are Dp the Db Dq Ep the Ob")
		if !strings.HasSuffix(e.Text, e.Extra+" the "+e.Object) {
			t.Fatal(e)
		}
		e = richTurn(r, "has", "the Os were with Dn earlier now they are with Sn")
		if !strings.HasSuffix(e.Text, "now they are with "+e.Subject) {
			t.Fatal(e)
		}
		e = richTurn(r, "plan", "Si will Dv the Ox to En Tu")
		if !strings.HasSuffix(e.Text, "the "+e.Object+" to "+e.Extra+" "+e.Time) || e.Subject != "i" {
			t.Fatal(e)
		}
	}
}
