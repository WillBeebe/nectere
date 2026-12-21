// Command wire replays a three-voice ranker's held-out picks over local Fari v1.
// It consumes predictions from stdin. It runs no inference and enacts no choice.
package main

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	voices   = 3
	fields   = 32
	bitBase  = 100
	pickBase = 200
)

// Accept numeric 0.0/1.0 fields from NumPy. Reject null, which would
// otherwise silently become a zero in an array of Go numbers.
type number uint16

func (n *number) UnmarshalJSON(raw []byte) error {
	v, err := strconv.ParseFloat(string(raw), 64)
	if err != nil || (v != 0 && v != 1 && v != 2) {
		return errors.New("expected a bit or zero-based voice index")
	}
	*n = number(v)
	return nil
}

type batch struct {
	Inputs  [][][]number `json:"inputs"`
	Picks   []number     `json:"picks"`
	Targets []number     `json:"targets"`
}

// A Fari stream is two-party. Each voice has its own stream with the same ranker.
type pair struct {
	voice, ranker *fari.Stream
	sayID         string
}

type turn struct {
	Voice   int      `json:"voice"` // zero-based channel, including the reply
	Kind    string   `json:"kind"`
	Tokens  []uint16 `json:"tokens"`
	ReplyTo int      `json:"reply_to_turn,omitempty"` // one-based position in the displayed transcript
}

type example struct {
	Sample     int    `json:"sample"`
	Transcript []turn `json:"transcript"`
	Pick       int    `json:"pick"`
	Target     int    `json:"target"`
}

type summary struct {
	Protocol string  `json:"protocol"`
	Input    string  `json:"input_sha256"`
	Samples  int     `json:"samples"`
	Verified int     `json:"verified_frames"`
	Correct  int     `json:"correct"`
	Accuracy float64 `json:"accuracy"`
	Example  example `json:"example"`
}

func send(tx, rx *fari.Stream, key nex.Identity, kind string, tokens []uint16, ref string) (fari.Frame, error) {
	pub, err := key.Public()
	if err != nil {
		return fari.Frame{}, err
	}
	packet, sent, err := tx.SignAs(pub.ID(), key, kind, tokens, ref)
	if err != nil {
		return fari.Frame{}, err
	}
	got, err := rx.Open(pub.ID(), packet)
	if err != nil {
		return fari.Frame{}, err
	}
	if got.ID != sent.ID || got.Sender != pub.ID() || got.Kind != kind ||
		got.ReplyTo != ref || !slices.Equal(got.Tokens, tokens) || tx.Root() != rx.Root() {
		return fari.Frame{}, errors.New("Fari endpoints disagree")
	}
	return got, nil
}

// No label enters this function. The returned pick is decoded from the opened reply.
type chooser func([voices][fields]int) (number, error)

func exchange(sample int, inputs [][]number, choose chooser) (example, error) {
	var result example
	if len(inputs) != voices || choose == nil {
		return result, errors.New("expected three voices and a chooser")
	}
	ranker, err := nex.NewIdentity()
	if err != nil {
		return result, err
	}
	judge, err := ranker.Public()
	if err != nil {
		return result, err
	}
	bundle := nex.Hash("beam/v1/three-voices/say-32x100..101/refer-200..202")
	var channels [voices]pair
	var opened [voices][fields]int
	for i, row := range inputs {
		if len(row) != fields || slices.Max(row) > 1 {
			return result, fmt.Errorf("voice %d needs 32 binary fields", i)
		}
		p := &channels[i]
		voiceKey, err := nex.NewIdentity()
		if err != nil {
			return result, err
		}
		speaker, err := voiceKey.Public()
		if err != nil {
			return result, err
		}
		call := fmt.Sprintf("beam-%d-%d", sample, i)
		p.voice, err = fari.NewV1(call, bundle, speaker, judge)
		if err != nil {
			return result, err
		}
		p.ranker, err = fari.NewV1(call, bundle, speaker, judge)
		if err != nil {
			return result, err
		}
		tokens := make([]uint16, fields)
		for j, x := range row {
			tokens[j] = bitBase + uint16(x)
		}
		got, err := send(p.voice, p.ranker, voiceKey, "say", tokens, "")
		if err != nil {
			return result, err
		}
		for j, token := range got.Tokens {
			opened[i][j] = int(token) - bitBase
			if opened[i][j] != int(row[j]) {
				return result, fmt.Errorf("voice %d field %d failed to round-trip", i, j)
			}
		}
		p.sayID = got.ID
		result.Transcript = append(result.Transcript, turn{Voice: i, Kind: got.Kind, Tokens: got.Tokens})
	}
	pick, err := choose(opened)
	if err != nil {
		return result, err
	}
	if pick >= voices {
		return result, errors.New("invalid choice")
	}
	selected := channels[pick]
	got, err := send(selected.ranker, selected.voice, ranker, "refer", []uint16{pickBase + uint16(pick)}, selected.sayID)
	if err != nil {
		return result, err
	}
	idx := int(got.Tokens[0]) - pickBase
	if idx < 0 || idx >= voices || channels[idx].sayID != got.ReplyTo {
		return result, errors.New("selection and cited voice disagree")
	}
	result.Sample, result.Pick = sample, idx
	result.Transcript = append(result.Transcript, turn{Voice: idx, Kind: got.Kind, Tokens: got.Tokens, ReplyTo: idx + 1})
	return result, nil
}

func check(r io.Reader) (summary, error) {
	h := sha256.New()
	dec := json.NewDecoder(io.TeeReader(r, h))
	dec.DisallowUnknownFields()
	var b batch
	if err := dec.Decode(&b); err != nil {
		return summary{}, err
	}
	n := len(b.Inputs)
	if dec.Decode(new(any)) != io.EOF || n == 0 || len(b.Picks) != n || len(b.Targets) != n {
		return summary{}, errors.New("expected one object with equal, nonempty inputs, picks and targets")
	}
	result := summary{Protocol: fari.ProtocolV1, Samples: n, Input: fmt.Sprintf("%x", h.Sum(nil))}
	for i, rows := range b.Inputs {
		trial, err := exchange(i, rows, func([voices][fields]int) (number, error) { return b.Picks[i], nil })
		if err != nil {
			return summary{}, fmt.Errorf("sample %d: %w", i, err)
		}
		result.Verified += len(trial.Transcript)
		trial.Target = int(b.Targets[i])
		if trial.Pick == trial.Target {
			result.Correct++
		}
		if i == 0 {
			result.Example = trial
		}
	}
	result.Accuracy = float64(result.Correct) / float64(n)
	return result, nil
}

func main() {
	exe := flag.String("predictor", "", "path to the trusted Swift executable built from bench.swift")
	model := flag.String("model", "", "path to the local Core ML model")
	flag.Parse()
	if *exe != "" || *model != "" {
		if err := measure(os.Stdin, os.Stdout, *exe, *model); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	result, err := check(os.Stdin)
	if err == nil {
		err = json.NewEncoder(os.Stdout).Encode(result)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
