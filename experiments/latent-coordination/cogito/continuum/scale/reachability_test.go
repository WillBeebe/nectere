package main

import (
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/scale/corpus"
	"testing"
)

func TestCopyLimits(t *testing.T) {
	p := probe{Example: corpus.Example{Op: "locate", Subject: "hat", Object: "red bag", Extra: "in"}}
	for s, ok := range map[string]bool{
		"my hat went into the red bag": true, "hat in red um bag": true,
		"my hat went into the bag red": false, "hat in the blue bag": false,
	} {
		p.Text = s
		if copyPossible(p) != ok {
			t.Error(s)
		}
	}
	p.Subject = "bag"
	p.Text = "bag in red"
	if copyPossible(p) {
		t.Error("reused bag")
	}
	p.Example = corpus.Example{Op: "who", Subject: "i", Extra: "uncle", Text: "who is my uncle"}
	if !copyPossible(p) {
		t.Error("possessive normalization")
	}
}
