// Command framecheck signs synthetic speaker dialogues with disposable keys and
// verifies each turn at a second, in-memory Nectere Fari endpoint.
package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

type turn struct {
	Sender string   `json:"sender"`
	Kind   string   `json:"kind"`
	Tokens []uint16 `json:"tokens"`
	Ref    *int     `json:"ref,omitempty"` // 1-based position in this conversation
}

type dialogue struct {
	ID     string `json:"id"`
	Frames []turn `json:"frames"`
}

type summary struct {
	Protocol  string         `json:"protocol"`
	Bundle    string         `json:"bundle_sha256"`
	Input     string         `json:"dialogues_sha256"`
	Dialogues int            `json:"dialogues"`
	Frames    int            `json:"verified_frames"`
	Kinds     map[string]int `json:"kinds"`
}

// The experiment supplies these token types. Fari itself treats tokens as opaque.
func inVocabulary(t turn) bool {
	slot := func(x uint16) bool { return 11 <= x && x <= 14 }
	value := func(x uint16) bool { return 101 <= x && x <= 108 }
	x := t.Tokens
	switch t.Kind {
	case "say":
		return len(x) == 4 && value(x[0]) && value(x[1]) && value(x[2]) && value(x[3])
	case "which":
		return len(x) == 1 && slot(x[0])
	case "clarify":
		return len(x) == 2 && slot(x[0]) && value(x[1])
	case "refer":
		return len(x) == 1 && (x[0] == 21 || x[0] == 22)
	}
	return false
}

type endpoint struct {
	key    nex.Identity
	public nex.Public
	stream *fari.Stream
}

func newPair(call, bundle string) ([2]endpoint, error) {
	var pair [2]endpoint
	var err error
	for i := range pair {
		pair[i].key, err = nex.NewIdentity()
		if err != nil {
			return pair, err
		}
		pair[i].public, err = pair[i].key.Public()
		if err != nil {
			return pair, err
		}
	}
	for i := range pair {
		pair[i].stream, err = fari.NewV1(call, bundle, pair[0].public, pair[1].public)
		if err != nil {
			return pair, err
		}
	}
	return pair, nil
}

func verify(d dialogue, bundle string) error {
	if len(d.Frames) == 0 {
		return errors.New("empty conversation")
	}
	pair, err := newPair(d.ID, bundle)
	if err != nil {
		return err
	}
	ids := make([]string, 0, len(d.Frames))
	for i, t := range d.Frames {
		if !inVocabulary(t) {
			return fmt.Errorf("turn %d outside speaker vocabulary", i+1)
		}
		tx, rx := pair[0], pair[1]
		if t.Sender == "b" {
			tx, rx = rx, tx
		} else if t.Sender != "a" {
			return fmt.Errorf("turn %d unknown sender", i+1)
		}
		ref := ""
		if t.Ref != nil {
			if *t.Ref < 1 || *t.Ref > len(ids) {
				return fmt.Errorf("turn %d reference is not in the prefix", i+1)
			}
			ref = ids[*t.Ref-1]
		}
		author := tx.public.ID()
		packet, sent, err := tx.stream.SignAs(author, tx.key, t.Kind, t.Tokens, ref)
		if err != nil {
			return fmt.Errorf("turn %d sign: %w", i+1, err)
		}
		got, err := rx.stream.Open(author, packet)
		if err != nil {
			return fmt.Errorf("turn %d open: %w", i+1, err)
		}
		if got.ID != sent.ID || got.Sender != author || got.Seq != i+1 || got.Kind != t.Kind ||
			got.ReplyTo != ref || !slices.Equal(got.Tokens, t.Tokens) || tx.stream.Root() != rx.stream.Root() {
			return fmt.Errorf("turn %d endpoints diverged", i+1)
		}
		ids = append(ids, got.ID)
	}
	return nil
}

func check(r io.Reader, bundle string) (summary, error) {
	var result summary
	digest := sha256.New()
	scanner := bufio.NewScanner(io.TeeReader(r, digest))
	seen := make(map[string]bool)
	kinds := make(map[string]int)
	for scanner.Scan() {
		var d dialogue
		dec := json.NewDecoder(bytes.NewReader(scanner.Bytes()))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&d); err != nil {
			return summary{}, fmt.Errorf("line %d: %w", len(seen)+1, err)
		}
		if dec.Decode(new(any)) != io.EOF || seen[d.ID] || d.ID == "" {
			return summary{}, fmt.Errorf("line %d: expected one dialogue with a unique id", len(seen)+1)
		}
		if err := verify(d, bundle); err != nil {
			return summary{}, fmt.Errorf("dialogue %q: %w", d.ID, err)
		}
		seen[d.ID] = true
		result.Frames += len(d.Frames)
		for _, t := range d.Frames {
			kinds[t.Kind]++
		}
	}
	if err := scanner.Err(); err != nil {
		return summary{}, err
	}
	if len(seen) == 0 {
		return summary{}, errors.New("no dialogues")
	}
	result.Protocol = fari.ProtocolV1
	result.Input = fmt.Sprintf("%x", digest.Sum(nil))
	result.Bundle = bundle
	result.Dialogues = len(seen)
	result.Kinds = kinds
	return result, nil
}

func run() error {
	bundle := flag.String("bundle", "", "path to the speaker checkpoint")
	flag.Parse()
	if *bundle == "" || flag.NArg() != 0 {
		return errors.New("usage: framecheck -bundle speaker/speaker.npz < speaker/dialogues.jsonl")
	}
	f, err := os.Open(*bundle)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return err
	}
	if n == 0 {
		return errors.New("empty bundle")
	}
	result, err := check(os.Stdin, fmt.Sprintf("%x", h.Sum(nil)))
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
