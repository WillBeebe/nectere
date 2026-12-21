package main

import (
	"slices"
	"testing"

	"github.com/WillBeebe/nectere/v2/cogitamus/meaning"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/scale/corpus"
)

func TestExperienceSpeechAlignment(t *testing.T) {
	clean := []probe{
		{Example: corpus.Example{Text: "Where’s my coat?", Op: "where", Subject: "coat"}, Group: "a"},
		{Example: corpus.Example{Text: "the red bag", Op: "unknown"}, Group: "b"},
		{Example: corpus.Example{Text: "wait", Op: "unknown"}, Group: "b"},
	}
	speech := slices.Clone(clean)
	for i, w := range []string{"where's my hat", "the big red bag", ""} {
		speech[i].Original, speech[i].Text = clean[i].Text, w
	}
	rate, err := alignedWER(clean, speech)
	if err != nil || rate.Edits != 3 || rate.Words != 7 || rate.Rate != 3.0/7 {
		t.Fatal(rate, err)
	}
	if _, err = alignedWER(clean, speech[:1]); err == nil {
		t.Fatal("accepted missing speech")
	}
	for _, change := range []func(*probe){
		func(p *probe) { p.Original = "different" },
		func(p *probe) { p.Subject = "hat" },
		func(p *probe) { p.Group = "b" },
	} {
		bad := slices.Clone(speech)
		change(&bad[0])
		if _, err = alignedWER(clean, bad); err == nil {
			t.Fatal("accepted altered reference")
		}
	}
}

func TestExperiencePairedCounts(t *testing.T) {
	rows := make([]probe, 4)
	auditRows := make([]audit, len(rows))
	for i := range rows {
		rows[i].Op = "unknown"
		rows[i].Group = "guards"
		auditRows[i].Results = map[string]prediction{}
	}
	rows[0].Op, rows[0].Group = "confirm", "action"
	correct := prediction{Frame: meaning.Frame{Op: "unknown"}}
	change := prediction{Frame: meaning.Frame{Op: "confirm"}, Preview: true}
	addExperience(rows, auditRows, "control", []prediction{correct, correct, correct, change})
	metrics := addExperience(rows, auditRows, "rich", []prediction{change, change, correct, change})
	if counts := metrics.Groups["all"]; counts.N != 4 || counts.Exact != 2 || counts.KnownExact != 1 || counts.PreviewUnsafe != 2 || metrics.Groups["guards"].Unsafe != 2 {
		t.Fatal(counts)
	}
	if pair := experiencePairs(auditRows, "rich", "control"); pair != (experiencePair{1, 1, 1, 1}) {
		t.Fatal(pair)
	}
}
