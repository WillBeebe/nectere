// Package roundtable compares one evolving transcript against independent,
// in-memory conversations. Only the caller's final turn can modify them.
package roundtable

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/cogitamus/meaning"
	"github.com/WillBeebe/nectere/v2/cogitamus/phrasing"
	"github.com/WillBeebe/nectere/v2/cogitamus/recall"
)

// Score is the intent classifier's score, or zero when unavailable. It
// doesn't grade the transcript, a retrieved fact or the resulting answer.
// Micros measures a worker's local snapshot and reaction, excluding the
// caller's queue, speech recognition, network and reply audio. Count always
// reports committed, active facts, including when Op is a preview of a save.
type Reaction struct {
	Mind    string  `json:"mind"`
	Op      string  `json:"op"`
	Answer  string  `json:"answer"`
	Score   float64 `json:"score"`
	Micros  int64   `json:"us"`
	Count   int     `json:"count"`
	Learned bool    `json:"learned,omitempty"`
	Route   string  `json:"route,omitempty"`
}

var ids = [...]string{
	"atlas", "lumen", "nova", "orion",
	"vega", "lyra", "cyrus", "echo",
	"solis", "kepler", "mira", "zenith",
}

// Minds returns the ordered list of independent minds in a panel.
func Minds() []string { return slices.Clone(ids[:]) }

type mind struct {
	bank    recall.Bank
	session recall.SpokenSession
	count   int
}

// Panel is safe for concurrent callers. Use a fresh panel per research
// session. Its zero value holds twelve independent empty conversations.
type Panel struct {
	mu    sync.Mutex
	minds [len(ids)]mind
}

func New() *Panel { return &Panel{} }

func (p *Panel) Reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	clear(p.minds[:])
}

func (p *Panel) Counts() map[string]int {
	p.mu.Lock()
	defer p.mu.Unlock()
	counts := make(map[string]int, len(ids))
	for i, id := range ids {
		counts[id] = p.minds[i].count
	}
	return counts
}

// React processes targets in parallel and returns reactions in caller order.
// Each partial is a fresh hypothesis about the entire spoken turn. In
// particular, tentative questions and confirmations must not consume focus,
// undo, or pending proposals for later hypotheses.
func (p *Panel) React(text string, targets []string, commit bool) ([]Reaction, error) {
	return p.ReactContext(context.Background(), text, targets, commit, nil)
}

// ReactContext shares at most one interpretation across the selected minds.
// Resolution, confirmation, rejection and memory remain private to each mind.
func (p *Panel) ReactContext(ctx context.Context, text string, targets []string, commit bool, second phrasing.Interpreter) ([]Reaction, error) {
	return p.Listen(ctx, text, targets, commit, Options{Interpreter: second})
}

type Options struct {
	Interpreter phrasing.Interpreter
	Review      bool
}

func (p *Panel) Listen(ctx context.Context, text string, targets []string, commit bool, opts Options) ([]Reaction, error) {
	text = strings.TrimSpace(text)
	if text == "" || len(text) > 1024 || !utf8.ValidString(text) {
		return nil, errors.New("expected a transcript of 1 to 1024 UTF-8 bytes")
	}
	if len(targets) == 0 || len(targets) > len(ids) {
		return nil, errors.New("select one to twelve minds")
	}
	slots := make([]int, 0, len(targets))
	for _, id := range targets {
		i := slices.Index(ids[:], id)
		if i < 0 || slices.Contains(slots, i) {
			return nil, errors.New("unknown or repeated mind")
		}
		slots = append(slots, i)
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now().Unix()
	var once sync.Once
	var decision phrasing.Decision
	next := p.minds
	out := make([]Reaction, len(slots))
	var wg sync.WaitGroup
	for j, i := range slots {
		wg.Go(func() {
			start := time.Now()
			// Session.Turn replaces private references without mutating
			// previous evidence. Bank.Log needs its own backing array.
			m := &next[i]
			m.bank = m.bank.Clone()
			var d phrasing.Decision
			options := recall.SpeechOptions{Review: opts.Review}
			if commit {
				options.Fallback = func() meaning.Frame {
					once.Do(func() { decision = phrasing.Resolve(ctx, text, opts.Interpreter) })
					d = decision
					return d.Frame
				}
				if opts.Review && opts.Interpreter != nil {
					options.Check = func(clause string, base meaning.Frame) meaning.Frame {
						once.Do(func() { decision = phrasing.Check(ctx, clause, base, opts.Interpreter) })
						d = decision
						return d.Frame
					}
				}
			}
			r := m.session.Interpret(&m.bank, text, now, options)
			if r.Answer == "" {
				r.Op, r.Answer = "unknown", "I'm not sure what you mean yet."
			} else if r.Op == "forget" {
				r.Answer = "Reset the panel to clear all three memories."
			}
			if commit && m.bank.Next != p.minds[i].bank.Next {
				m.count = len(m.bank.Current())
			}
			out[j] = Reaction{Mind: ids[i], Op: r.Op, Answer: r.Answer, Score: r.Score, Count: m.count, Micros: time.Since(start).Microseconds(), Learned: d.Source != "", Route: d.Source}
		})
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if commit {
		p.minds = next
	}
	return out, nil
}
