// Command paraphrase replays each turn against fresh, isolated conversations.
// The scoring key is consumed only after interpretation. Never send it to a model.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/cogitamus/meaning"
	"github.com/WillBeebe/nectere/v2/cogitamus/phrasing"
	"github.com/WillBeebe/nectere/v2/cogitamus/phrasing/ollama"
	"github.com/WillBeebe/nectere/v2/cogitamus/recall"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/voice"
)

type turn struct {
	Text, Op, Subject, Object, Extra string
	Index                            int
}

func read[T any](path string) []T {
	f, err := os.Open(path)
	must(err)
	defer f.Close()
	var out []T
	s := bufio.NewScanner(f)
	for s.Scan() {
		var v T
		must(json.Unmarshal(s.Bytes(), &v))
		out = append(out, v)
	}
	must(s.Err())
	return out
}
func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

type call struct {
	Text   string        `json:"text"`
	Frame  meaning.Frame `json:"frame"`
	MS     int64         `json:"ms"`
	Failed bool          `json:"failed,omitempty"`
}
type tape struct {
	model  phrasing.Interpreter
	writer *json.Encoder
	calls  []call
	times  []int64
}

func (t *tape) Interpret(ctx context.Context, text string) (meaning.Frame, error) {
	var c call
	if t.model == nil {
		if len(t.calls) == 0 || t.calls[0].Text != text {
			log.Fatal("replay out of order")
		}
		c, t.calls = t.calls[0], t.calls[1:]
	} else {
		start := time.Now()
		f, err := t.model.Interpret(ctx, text)
		c = call{text, f, time.Since(start).Milliseconds(), err != nil}
		must(t.writer.Encode(c))
	}
	t.times = append(t.times, c.MS)
	if c.Failed {
		return meaning.Frame{}, fmt.Errorf("interpreter abstained on error")
	}
	return c.Frame, nil
}

type stats struct {
	Errors                                                                int
	Locate, Where, Abstain                                                int
	WrongAutomatic, WrongProposal, Unanswered, Local, Consulted, Returned int
}
type report struct {
	Counts          map[string]stats
	Calls           int
	MedianMS, P95MS int64
}

func run(text string, mode string, model phrasing.Interpreter, review, verify bool, archived *phrasing.Model) (got turn, action string, d phrasing.Decision) {
	var s recall.SpokenSession
	var b recall.Bank
	var fallback func() meaning.Frame
	if mode != "base" {
		fallback = func() meaning.Frame {
			resolve := phrasing.Resolve
			if archived != nil {
				resolve = archived.Resolve
			}
			d = resolve(context.Background(), text, model)
			return d.Frame
		}
	}
	opts := recall.SpeechOptions{Fallback: fallback, Review: review}
	if verify {
		opts.Check = func(clause string, base meaning.Frame) meaning.Frame {
			d = phrasing.Check(context.Background(), clause, base, model)
			return d.Frame
		}
	}
	r := s.Interpret(&b, text, 1, opts)
	action = r.Op
	if (review || d.Source != "") && len(b.Log) > 0 {
		log.Fatal("unconfirmed learned write")
	}
	switch r.Op {
	case "confirm":
		// Inspect the proposed fact in a disposable session only.
		if s.Interpret(&b, "Yes.", 2, recall.SpeechOptions{Review: review}).Op != "save" {
			return turn{Op: "wrong"}, action, d
		}
		fallthrough
	case "save":
		if len(b.Log) == 1 {
			e := b.Log[0]
			return turn{Op: "locate", Subject: strings.ToLower(e.Subject), Object: strings.ToLower(e.Object), Extra: e.Verb}, action, d
		}
	case "unknown":
		// Prove this was a location query against the model's own predicted
		// name. No test label is used to seed this independent read.
		if s.Focus != "" {
			key := s.Focus
			b.Log = []recall.Fact{{ID: 1, Edge: recall.Edge{Subject: key, Verb: "on", Object: "test shelf"}}}
			b.Next = 1
			s = recall.SpokenSession{}
			cached := func() meaning.Frame { return d.Frame }
			check := s.Interpret(&b, text, 1, recall.SpeechOptions{Fallback: cached, Review: review})
			if check.Op == "where" && len(check.Evidence) == 1 && check.Evidence[0].Subject == key && len(b.Log) == 1 {
				return turn{Op: "where", Subject: strings.ToLower(key)}, action, d
			}
		}
	case "chat", "clarify", "decline":
		return turn{Op: "unknown"}, action, d
	}
	return turn{Op: "wrong"}, action, d
}
func main() {
	url := flag.String("url", "", "base URL to record fresh interpreter results")
	model := flag.String("model", "", "local interpreter model")
	trace := flag.String("trace", "", "ordered JSONL replay, or new path for recording")
	replicate := flag.Bool("replicate", false, "use the second panel and enable microphone review for the new routes")
	transfer := flag.Bool("transfer", false, "test the final disagreement check against fallback alone")
	small := flag.Bool("small", false, "compare base and small only")
	details := flag.Bool("details", false, "emit per-row outcomes to stderr")
	flag.Parse()
	panelName, audioName, tapeName := "blind", "audio", "consults"
	if *replicate {
		panelName, audioName, tapeName = "replication", "replication-audio", "replication-consults"
	}
	modes := []string{"base", "small", "hybrid"}
	if *transfer {
		if *replicate {
			log.Fatal("select only one panel")
		}
		panelName, audioName, tapeName = "transfer", "transfer-audio", "transfer-consults"
		modes = []string{"base", "small", "fallback", "hybrid"}
	}
	if *trace == "" {
		if *url != "" {
			log.Fatal("recording requires a new -trace path")
		}
		*trace = "testdata/" + tapeName + ".jsonl"
	}
	panel := read[turn]("testdata/" + panelName + ".jsonl")
	audio := read[turn]("testdata/" + audioName + ".jsonl")
	if len(panel) != 60 || len(audio) != len(panel) {
		log.Fatal("incomplete paired data")
	}
	t := &tape{}
	if *small {
		t = nil
	} else {
		if *url == "" {
			t.calls = read[call](*trace)
		} else {
			client, err := ollama.New(*url, *model)
			must(err)
			t.model = client
			f, err := os.OpenFile(*trace, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
			must(err)
			defer f.Close()
			t.writer = json.NewEncoder(f)
		}
	}
	results := compare(panel, audio, t, modes, panelName, *details)
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	must(enc.Encode(results))
}

func compare(panel, audio []turn, t *tape, modes []string, panelName string, details bool) report {
	results := report{Counts: map[string]stats{}}
	transfer := panelName == "transfer"
	var archived *phrasing.Model
	if !transfer {
		b, err := os.ReadFile("testdata/initial-weights.json.gz")
		must(err)
		archived, err = phrasing.Load(b)
		must(err)
	}
	for _, channel := range []string{"text", "speech"} {
		for _, mode := range modes {
			var teacher phrasing.Interpreter
			if mode == "hybrid" || mode == "fallback" {
				if t == nil {
					continue
				}
				teacher = t
			}
			var st stats
			for i, key := range panel {
				text := key.Text
				if channel == "speech" {
					if audio[i].Index != i+1 {
						log.Fatal("unaligned audio")
					}
					text = audio[i].Text
				}
				got, action, d := run(voice.Normalize(text), mode, teacher, panelName != "blind" && mode != "base", transfer && mode == "hybrid", archived)
				if d.Consulted {
					st.Consulted++
				}
				if d.Failed {
					st.Errors++
				}
				if d.Source == "local" {
					st.Local++
				}
				if d.Source == "assistant" {
					st.Returned++
				}
				want := turn{Op: key.Op, Subject: key.Subject, Object: key.Object, Extra: key.Extra}
				hit := got == want
				switch {
				case hit && key.Op == "where":
					st.Where++
				case hit && key.Op == "locate":
					st.Locate++
				case hit && key.Op == "unknown":
					st.Abstain++
				case action == "save":
					st.WrongAutomatic++
				case action == "confirm":
					st.WrongProposal++
				default:
					st.Unanswered++
				}
				if details {
					fmt.Fprintf(os.Stderr, "%s %s %d %s %t %s %s %q %q\n", channel, mode, i+1, key.Op, hit, action, d.Source, text, got.Subject+"|"+got.Extra+"|"+got.Object)
				}
			}
			results.Counts[channel+"/"+mode] = st
		}
	}
	if t == nil {
		return results
	}
	if len(t.calls) > 0 {
		log.Fatal("unused interpreter calls")
	}
	if n := len(t.times); n > 0 {
		slices.Sort(t.times)
		results.Calls = n
		results.MedianMS = t.times[(n-1)/2]
		results.P95MS = t.times[(n*95+99)/100-1]
	}
	return results
}
