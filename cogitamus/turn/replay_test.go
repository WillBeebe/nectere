package turn

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"testing"

	"github.com/WillBeebe/nectere/v2/cogitamus/turn/internal/rules"
)

const warm = "../../experiments/latent-coordination/cogito/audio/warm/"

type event struct {
	MS    int
	Text  string
	Slots *Pair
	Route *int
}

type recording struct {
	Name, Final  string
	Changes      []event
	End          int    `json:"end_ms"`
	SpeechEnd    int    `json:"speech_end_ms"`
	Hash         string `json:"pcm_sha256"`
	Stable       *int   `json:"stable_vs_end_ms"`
	Slots        *Pair
	Route        *int
	Expected     Pair
	Early, Exact bool
	Correct      bool `json:"correct_route"`
}

// This is the experiment's scoring oracle. No model or weights are needed.
func oracle(p Pair) int {
	route := 0
	if p[0] >= 2 {
		route++
	}
	if p[1] >= 7 {
		route++
	}
	return route
}

func checkEvent(t *testing.T, e event) (Pair, bool) {
	t.Helper()
	p, ok := Parse(e.Text)
	if ok != (e.Slots != nil) || ok != (e.Route != nil) || ok && (p != *e.Slots || oracle(p) != *e.Route) {
		t.Fatal("unexpected slots or route", e)
	}
	return p, ok
}

// Only this input was retained. Verify the input prefix separately from
// the synthesized answer and replace everything after it with quiet frames.
func replayPCM(t *testing.T, r recording, wait int) {
	t.Helper()
	wav, err := os.ReadFile(warm + "late-fix.wav")
	size := r.SpeechEnd / FrameMS * Samples * 2
	if err != nil || len(wav) < 44+size || string(wav[:4]) != "RIFF" || string(wav[8:16]) != "WAVEfmt " || string(wav[36:40]) != "data" {
		t.Fatal("missing original PCM", err)
	}
	pcm := wav[44 : 44+size]
	if fmt.Sprintf("%x", sha256.Sum256(pcm)) != r.Hash {
		t.Fatal("input hash differs")
	}
	listener, err := New(wait)
	if err != nil {
		t.Fatal(err)
	}
	var text string
	change := 0
	for i := 0; i < size+90*Samples*2; i += Samples * 2 {
		var samples [Samples]int16
		if i < size {
			for j := range samples {
				samples[j] = int16(binary.LittleEndian.Uint16(pcm[i+j*2:]))
			}
		}
		ms := (i/(Samples*2) + 1) * FrameMS
		if change < len(r.Changes) && r.Changes[change].MS == ms {
			text = r.Changes[change].Text
			change++
		}
		got, err := listener.Advance(samples[:], text)
		if err != nil {
			t.Fatal(err)
		}
		current := r.Changes[change-1].Slots
		if got.Complete != (current != nil) || current != nil && got.Provisional != *current {
			t.Fatal("provisional mismatch", wait, ms)
		}
		if got.Ended {
			if ms != r.End || change != len(r.Changes) {
				t.Fatalf("%d ms wait ended at %d, expected %d", wait, ms, r.End)
			}
			pair, valid, err := listener.Finish(r.Final)
			if err != nil || !valid || pair != *r.Slots {
				t.Fatal(pair, valid, err)
			}
			return
		}
	}
	t.Fatal("no endpoint", wait)
}

func TestWarm(t *testing.T) {
	type counts struct {
		Exact, Early, Total int
		Correct             int `json:"correct_route"`
	}
	var report struct {
		Results map[string]struct {
			Cases   []recording
			Summary counts
		}
	}
	b, err := os.ReadFile(warm + "results.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &report); err != nil {
		t.Fatal(err)
	}
	for _, setting := range []struct{ wait, exact int }{{240, 6}, {480, 8}, {800, 10}} {
		rows := report.Results[strconv.Itoa(setting.wait)]
		seen := map[string]bool{}
		var total counts
		for _, r := range rows.Cases {
			if seen[r.Name] || len(r.Changes) == 0 || r.Changes[0].MS != FrameMS {
				t.Fatal("incomplete trace", r.Name)
			}
			seen[r.Name] = true
			last, since := 0, 0
			for _, e := range r.Changes {
				if e.MS <= last || e.MS%FrameMS != 0 || e.MS > r.End {
					t.Fatal(r.Name, e)
				}
				last = e.MS
				p, valid := checkEvent(t, e)
				if !valid || p != r.Expected {
					since = 0
				} else if since == 0 {
					since = last
				}
			}
			p, ok := checkEvent(t, event{r.End, r.Final, r.Slots, r.Route})
			early := r.End < r.SpeechEnd
			exact := ok && !early && p == r.Expected
			correct := ok && !early && *r.Route == oracle(r.Expected)
			if early != r.Early || exact != r.Exact || correct != r.Correct {
				t.Fatal("grading mismatch", r.Name)
			}
			if since == 0 {
				since = r.End
			}
			if exact != (r.Stable != nil) || exact && since-r.SpeechEnd != *r.Stable {
				t.Fatal("stability", r.Name)
			}
			total.Total++
			if early {
				total.Early++
			}
			if exact {
				total.Exact++
			}
			if correct {
				total.Correct++
			}
			if r.Name == "Samantha-late_fix" {
				replayPCM(t, r, setting.wait)
			}
		}
		if !seen["Samantha-late_fix"] || total != rows.Summary || total != (counts{setting.exact, 10 - setting.exact, 10, setting.exact}) {
			t.Fatal(setting.wait, total, rows.Summary)
		}
		t.Logf("%d ms wait, archived grades %+v", setting.wait, total)
	}
}

func TestFari(t *testing.T) {
	b, err := os.ReadFile("policy.fari")
	if err != nil || fmt.Sprintf("%x", sha256.Sum256(b)) != rules.SourceSHA256 {
		t.Fatal("regenerate Fari source", err)
	}
	for delay := FrameMS; delay <= 1600; delay += FrameMS {
		for quiet := 0; quiet <= 1600; quiet += FrameMS {
			for _, complete := range []bool{false, true} {
				got, err := rules.Endpoint(complete, uint64(quiet), uint64(delay))
				if err != nil || got != (quiet >= 1600 || complete && quiet >= delay) {
					t.Fatal(delay, quiet, complete, err)
				}
			}
		}
	}
}
