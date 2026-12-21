package main

import (
	"fmt"
	"testing"

	"github.com/WillBeebe/nectere/v2/cogitamus/lookahead"
	"github.com/WillBeebe/nectere/v2/cogitamus/meaning"
)

// BenchmarkVoiceRoutes times only the authorized catalog lookup on the same
// predicted frames as the paired replay. Include rejections and misses.
// One iteration is one request. Use a multiple of 2688 for balanced coverage.
func BenchmarkVoiceRoutes(b *testing.B) {
	var study struct {
		Combined struct {
			Panels map[string]struct {
				SHA    string                            `json:"sha256"`
				Models map[string]map[string]routeCounts `json:"models"`
			}
			Matches map[string][]int `json:"training_matches"`
		}
	}
	read("../lookahead/results.json", &study)
	var model lookahead.Network
	read("../lookahead/future.json", &model)
	panels := study.Combined.Panels
	voice := probes("experience/routes_kokoro.jsonl")
	rows := storedPredictions(b, "routes-voice", panels["voice_all"].SHA, voice)
	excluded := map[int]bool{}
	for _, indexes := range study.Combined.Matches {
		for _, i := range indexes {
			excluded[i/6] = true
		}
	}
	catalog := rooms(len(rows) * roomsPerUtterance)
	type call struct {
		c lookahead.Catalog
		f meaning.Frame
	}
	var calls []call
	for i, row := range rows {
		if excluded[i/6] {
			continue
		}
		for j := range roomsPerUtterance {
			for _, s := range fits {
				calls = append(calls, call{catalog[i*roomsPerUtterance+j].choices, row.Results["rich_"+s].Frame})
			}
		}
	}
	if len(calls) != 2688 {
		b.Fatal("check benchmark population", len(calls))
	}
	for _, cap := range []int{8, 16, 32} {
		for _, arm := range []struct {
			name string
			rank lookahead.Rank
		}{
			{"depth", lookahead.DepthFirst}, {"hand", lookahead.Evidence}, {"future", model.Rank},
		} {
			key := fmt.Sprintf("%s_%d", arm.name, cap)
			b.Run(key, func(b *testing.B) {
				var reads, hits int
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					q := calls[i%len(calls)]
					got := q.c.Locate(q.f, true, cap, arm.rank)
					reads += got.Reads
					if got.Place != "" {
						hits++
					}
				}
				b.StopTimer()
				if b.N%len(calls) == 0 {
					var expectedReads, expectedHits int
					for _, s := range fits {
						c := panels["voice_unseen"].Models["rich_"+s][key]
						expectedReads += c.Reads
						expectedHits += c.Verified + c.WrongItem
					}
					if reads != expectedReads*(b.N/len(calls)) || hits != expectedHits*(b.N/len(calls)) {
						b.Fatal("timed output differs from replay", reads, hits)
					}
				}
				b.ReportMetric(float64(reads)/float64(b.N), "reads/op")
			})
		}
	}
}
