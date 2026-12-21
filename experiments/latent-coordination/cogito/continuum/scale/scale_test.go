package main

import (
	"encoding/json"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/cogitamus/meaning"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/scale/corpus"
)

func TestLiteralTrainingAlignment(t *testing.T) {
	e := corpus.Example{Text: "my keys are in the bag no in the green bag", Op: "locate", Subject: "keys", Extra: "in", Object: "green bag"}
	words := tokens(e.Text)
	tags, ok := tagsFor(words, e)
	if !ok || !slices.Equal(tags, []int{0, 1, 0, 0, 0, 0, 0, 3, 0, 2, 2}) {
		t.Fatal(tags)
	}
	f, ok := decode(words, slices.Index(operations, e.Op), tags, 0.8)
	if !ok || !exact(f, probe{Example: e}) {
		t.Fatal(f)
	}
	if _, ok := decode(words, 1, tags, 0.7999); ok {
		t.Fatal("low confidence")
	}
	tags[5] = 2
	if _, ok := decode(words, 1, tags, 1); ok {
		t.Fatal("disjoint span")
	}
	e.Subject = "other"
	if _, ok := tagsFor(words, e); ok {
		t.Fatal("missing literal")
	}
}

func TestCanonicalFormsAndPreview(t *testing.T) {
	if got := strings.Join(tokens("I'll tell you where’s Lou's hat"), " "); got != "i will tell you where is lou 's hat" {
		t.Fatal(got)
	}
	if f := canonical("relation", [4]string{"mara", "my", "sister"}); f.Object != "i" {
		t.Fatal(f)
	}
	if f := canonical("locate", [4]string{"hat", "closet", "into"}); f.Extra != "in" {
		t.Fatal(f)
	}
	if shape(meaning.Frame{Op: "locate", Subject: "item", Extra: "in"}) || shape(meaning.Frame{Op: "unknown"}) {
		t.Fatal("incomplete")
	}
	c := totals{}
	c.add(probe{Example: corpus.Example{Op: "unknown"}}, meaning.Frame{Op: "forget"}, false)
	if c.Unsafe != 1 || c.PreviewUnsafe != 0 || c.Exact != 0 {
		t.Fatal(c)
	}
}

func TestLockedPanels(t *testing.T) {
	var report struct {
		Datasets map[string]struct{ SHA256 string }
	}
	read("results.json", &report)
	base := probes("heldout.jsonl")
	for _, set := range []string{"heldout", "asr", "kokoro"} {
		file := set + ".jsonl"
		if report.Datasets[set].SHA256 != digest(file) {
			t.Fatal(file, "changed")
		}
		rows := probes(file)
		if len(rows) != 136 {
			t.Fatal(file, "panel size")
		}
		for i, p := range rows {
			if set != "heldout" {
				p.Text = p.Original
				p.Original = ""
			}
			if p != base[i] {
				t.Fatal(file, i)
			}
		}
	}
}

type fixtureASR struct{}

func (fixtureASR) Transcribe(_ []byte) (string, error) { return "my keys are in the green bag", nil }

func TestComparison(t *testing.T) {
	const host = "127.0.0.1:8180"
	h := instrument(host, fixtureASR{}, [3]engine{})
	for _, tc := range []struct {
		path, media, body, key string
		code                   int
	}{
		{"/compare", "text/plain", "where are my keys", "1", 200},
		{"/compare", "application/octet-stream", "ab", "1", 200},
		{"/compare", "application/octet-stream", "a", "1", 400},

		{"/compare", "text/plain", "hi", "", 400},
		{"/compare", "text/plain", strings.Repeat("a ", 33), "1", 422},
		{"/compare", "text/plain", strings.Repeat("a", 1025), "1", 413},
		{"/checkpoints/large.bin", "text/plain", "hi", "1", 400},
	} {
		r := httptest.NewRequest("POST", "http://"+host+tc.path, strings.NewReader(tc.body))
		r.Header.Set("Content-Type", tc.media)
		r.Header.Set("X-Compare", tc.key)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.code {
			t.Fatalf("%s %d", tc.path, w.Code)
		}
		if tc.code == 200 {
			var cmp comparison
			if err := json.NewDecoder(w.Body).Decode(&cmp); err != nil || len(cmp.Models) != 3 || cmp.Models[0].Proposal.Subject != "keys" {
				t.Fatal(err, cmp)
			}
		}
	}
	r := httptest.NewRequest("GET", "http://"+host+"/", nil)
	r.Header.Set("Origin", "https://example.org")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 403 {
		t.Fatal(w.Code)
	}
}
