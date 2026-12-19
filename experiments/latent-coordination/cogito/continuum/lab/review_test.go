package main

import (
	"strings"
	"testing"
)

func TestReviewAtMicrophoneStart(t *testing.T) {
	_, c := fresh()
	c.open(t)
	c.targets = "atlas"
	c.review = "1"
	c.post(t, "/start", 0, nil, 400)
	c.input = "microphone"
	c.review = "yes"
	c.post(t, "/start", 0, nil, 400)
	turn := func(text, op string, count int) {
		t.Helper()
		c.review = "1"
		c.start(t, "atlas,lumen,nova")
		c.review = "" // the header cannot be revoked mid-turn
		p := c.feed(t, text, 0, 5, true)
		for _, r := range p.Reactions {
			if r.Op != op || r.Count != count {
				t.Fatal(r)
			}
		}
	}
	turn("And green keys are in the bag.", "confirm", 0)
	turn("No.", "cancel", 0)
	turn("My keys are in the bag and the bag is in the car.", "clarify", 0)
	turn("Yes.", "unknown", 0)
	turn("And green keys are in the bag.", "confirm", 0)
	turn("Yes.", "save", 1)
	c.review = "1"
	c.start(t, "atlas")
	r := c.feed(t, "Any idea where my green keys went?", 0, 5, true).Reactions[0]
	if r.Op != "where" || !strings.Contains(r.Answer, "green keys") || r.Count != 1 {
		t.Fatal(r)
	}
}
