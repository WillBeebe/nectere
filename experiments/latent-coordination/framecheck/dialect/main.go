// Command dialect replays the learned one-symbol channel over signed Fari.
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Reject null entries, which encoding/json would otherwise decode as zero.
type index uint16

func (i *index) UnmarshalJSON(raw []byte) error {
	n, err := strconv.ParseUint(string(raw), 10, 16)
	*i = index(n)
	return err
}

type dialect struct {
	Words   []index   `json:"words"`
	Answers [][]index `json:"answers"`
	Heldout []index   `json:"heldout"`
	Bundle  string    `json:"bundle"`
}

func (d dialect) validate() error {
	if _, err := hex.DecodeString(d.Bundle); err != nil || len(d.Bundle) != 64 || d.Bundle != strings.ToLower(d.Bundle) {
		return errors.New("expected a lowercase SHA-256 bundle digest")
	}
	if len(d.Words) != 64 || slices.Max(d.Words) > 7 || len(d.Answers) != 8 {
		return errors.New("expected 64 words in 0..7 and eight answer rows")
	}
	for _, row := range d.Answers {
		if len(row) != 6 || slices.Max(row) > 1 {
			return errors.New("each answer must contain six bits")
		}
	}
	var seen [64]bool
	if len(d.Heldout) != 16 {
		return errors.New("expected 16 held-out worlds")
	}
	for _, w := range d.Heldout {
		if w >= 64 || seen[w] {
			return errors.New("expected distinct held-out worlds in 0..63")
		}
		seen[w] = true
	}
	return nil
}

type endpoint struct {
	key    nex.Identity
	pub    nex.Public
	stream *fari.Stream
}

func send(from, to endpoint, kind string, tokens []uint16, ref string) (fari.Frame, error) {
	author := from.pub.ID()
	packet, sent, err := from.stream.SignAs(author, from.key, kind, tokens, ref)
	if err != nil {
		return fari.Frame{}, err
	}
	got, err := to.stream.Open(author, packet)
	if err != nil {
		return fari.Frame{}, err
	}
	if got.ID != sent.ID || got.Sender != author || got.Kind != kind || got.ReplyTo != ref ||
		!slices.Equal(got.Tokens, tokens) || from.stream.Root() != to.stream.Root() {
		return fari.Frame{}, errors.New("Fari replicas diverged")
	}
	return got, nil
}

// Only the verified word selects an answer. The receiver has no world index,
// target bits or split label.
func exchange(bundle string, word index, answers [][]index) ([]uint16, error) {
	var a, b endpoint
	var err error
	for _, e := range []*endpoint{&a, &b} {
		e.key, err = nex.NewIdentity()
		if err != nil {
			return nil, err
		}
		e.pub, err = e.key.Public()
		if err != nil {
			return nil, err
		}
	}
	for _, e := range []*endpoint{&a, &b} {
		e.stream, err = fari.NewV1("one-symbol", bundle, a.pub, b.pub)
		if err != nil {
			return nil, err
		}
	}
	heard, err := send(a, b, "say", []uint16{301 + uint16(word)}, "")
	if err != nil {
		return nil, err
	}
	response := make([]uint16, 6)
	for j, bit := range answers[heard.Tokens[0]-301] {
		response[j] = 401 + uint16(bit)
	}
	got, err := send(b, a, "refer", response, heard.ID)
	return got.Tokens, err
}

type counts struct {
	Worlds  int `json:"worlds"`
	Exact   int `json:"exact_worlds"`
	Bits    int `json:"bits"`
	Correct int `json:"correct_bits"`
}

func (c *counts) add(correct int) {
	c.Worlds++
	c.Bits += 6
	c.Correct += correct
	if correct == 6 {
		c.Exact++
	}
}

type summary struct {
	Protocol string `json:"protocol"`
	Bundle   string `json:"bundle_sha256"`
	Input    string `json:"wire_sha256"`
	Frames   int    `json:"verified_frames"`
	Total    counts `json:"total"`
	Heldout  counts `json:"heldout"`
}

func check(r io.Reader) (summary, error) {
	digest := sha256.New()
	dec := json.NewDecoder(io.TeeReader(r, digest))
	dec.DisallowUnknownFields()
	var d dialect
	if err := dec.Decode(&d); err != nil {
		return summary{}, err
	}
	if dec.Decode(new(any)) != io.EOF {
		return summary{}, errors.New("expected one JSON object")
	}
	if err := d.validate(); err != nil {
		return summary{}, err
	}
	report := summary{Protocol: fari.ProtocolV1, Bundle: d.Bundle, Input: fmt.Sprintf("%x", digest.Sum(nil))}
	for w, word := range d.Words {
		got, err := exchange(d.Bundle, word, d.Answers)
		if err != nil {
			return summary{}, fmt.Errorf("world %d: %w", w, err)
		}
		report.Frames += 2
		correct := 0
		for j, token := range got {
			if int(token)-401 == (w>>j)&1 {
				correct++
			}
		}
		report.Total.add(correct)
		if slices.Contains(d.Heldout, index(w)) {
			report.Heldout.add(correct)
		}
	}
	return report, nil
}

func main() {
	report, err := check(os.Stdin)
	if err == nil {
		err = json.NewEncoder(os.Stdout).Encode(report)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
