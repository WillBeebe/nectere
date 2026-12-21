package main

import (
	"strconv"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

// One op is two fresh streams, a four-frame dialogue and a final root check.
// Subtimings average the four calls to each method. Reuse disposable keys.
// This excludes model inference, transport, persistence and task settlement.
func BenchmarkFariV1Dialogue(b *testing.B) {
	bundle := nex.Hash("speaker-benchmark")
	pair, err := newPair("warmup", bundle)
	if err != nil {
		b.Fatal(err)
	}
	authors := [2]string{pair[0].public.ID(), pair[1].public.ID()}
	turns := [...]turn{
		{Kind: "say", Tokens: []uint16{103, 106, 104, 102}},
		{Kind: "which", Tokens: []uint16{12}},
		{Kind: "clarify", Tokens: []uint16{12, 106}},
		{Kind: "refer", Tokens: []uint16{22}},
	}
	var signing, opening time.Duration
	var calls, size int
	for b.Loop() {
		calls++
		id := "dialogue-" + strconv.Itoa(calls)
		for i := range pair {
			pair[i].stream, err = fari.NewV1(id, bundle, pair[0].public, pair[1].public)
			if err != nil {
				b.Fatal(err)
			}
		}
		ref := ""
		for i, t := range turns {
			author := authors[i%2]
			tx, rx := &pair[i%2], &pair[1-i%2]
			start := time.Now()
			payload, sent, err := tx.stream.SignAs(author, tx.key, t.Kind, t.Tokens, ref)
			signing += time.Since(start)
			if err != nil {
				b.Fatal(err)
			}
			start = time.Now()
			got, err := rx.stream.Open(author, payload)
			opening += time.Since(start)
			if err != nil {
				b.Fatal(err)
			}
			if sent.ID != got.ID || got.ReplyTo != ref {
				b.Fatal("frame mismatch")
			}
			ref = got.ID
			size += len(payload)
		}
		if pair[0].stream.Root() != pair[1].stream.Root() {
			b.Fatal("stream root mismatch")
		}
	}
	frames := float64(calls * len(turns))
	b.ReportMetric(float64(signing.Nanoseconds())/frames, "ns/sign")
	b.ReportMetric(float64(opening.Nanoseconds())/frames, "ns/open")
	b.ReportMetric(float64(size)/frames, "bytes/frame")
}
