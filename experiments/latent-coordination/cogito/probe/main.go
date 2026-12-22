// Command probe verifies one fixed owner consultation per synthetic world.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

const vocabulary = "cogitamus/probe/v1/say(7,7)/which(7,7)/clarify(label:0..2)"

type row struct {
	ID     int64  `json:"id"`
	Answer uint16 `json:"answer"`
}

func parse(line []byte) (row, error) {
	bad := errors.New("expected one integer id and one integer answer in 0..2")
	d := json.NewDecoder(bytes.NewReader(line))
	if x, err := d.Token(); err != nil || x != json.Delim('{') {
		return row{}, bad
	}
	var id *int64
	var answer *uint16
	for d.More() {
		key, err := d.Token()
		if err != nil {
			return row{}, bad
		}
		switch key {
		case "id":
			if id != nil || d.Decode(&id) != nil || id == nil {
				return row{}, bad
			}
		case "answer":
			if answer != nil || d.Decode(&answer) != nil || answer == nil || *answer > 2 {
				return row{}, bad
			}
		default:
			return row{}, bad
		}
	}
	if x, err := d.Token(); err != nil || x != json.Delim('}') || d.Decode(new(any)) != io.EOF || id == nil || answer == nil {
		return row{}, bad
	}
	return row{*id, *answer}, nil
}

type endpoint struct {
	key    nex.Identity
	pub    nex.Public
	stream *fari.Stream
}

func pair(id int64) ([2]endpoint, error) {
	var peers [2]endpoint
	var err error
	for i := range peers {
		peers[i].key, err = nex.NewIdentity()
		if err != nil {
			return peers, err
		}
		peers[i].pub, err = peers[i].key.Public()
		if err != nil {
			return peers, err
		}
	}
	for i := range peers {
		peers[i].stream, err = fari.NewV1(fmt.Sprintf("probe-%d", id), nex.Hash(vocabulary), peers[0].pub, peers[1].pub)
		if err != nil {
			return peers, err
		}
	}
	return peers, nil
}

func send(from, to endpoint, kind string, tokens []uint16, ref string) (fari.Frame, error) {
	seq := to.stream.Count() + 1
	sender := from.pub.ID()
	packet, sent, err := from.stream.SignAs(sender, from.key, kind, tokens, ref)
	if err != nil {
		return fari.Frame{}, err
	}
	got, err := to.stream.Open(sender, packet)
	if err != nil {
		return fari.Frame{}, err
	}
	if got.ID != sent.ID || got.Sender != sender || got.Kind != kind || got.Seq != seq || got.ReplyTo != ref || !slices.Equal(got.Tokens, tokens) || from.stream.Root() != to.stream.Root() {
		return fari.Frame{}, errors.New("Fari endpoints disagree")
	}
	return got, nil
}

func consult(owner, listener endpoint, label uint16) (uint16, error) {
	offer, err := send(owner, listener, "say", []uint16{7, 7}, "")
	if err != nil {
		return 0, err
	}
	q, err := send(listener, owner, "which", offer.Tokens, offer.ID)
	if err != nil {
		return 0, err
	}
	a, err := send(owner, listener, "clarify", []uint16{label}, q.ID)
	if err != nil {
		return 0, err
	}
	return a.Tokens[0], nil
}

func run(r io.Reader, w io.Writer) error {
	scan, enc := bufio.NewScanner(r), json.NewEncoder(w)
	seen := make(map[int64]bool)
	for scan.Scan() {
		in, err := parse(scan.Bytes())
		if err != nil {
			return fmt.Errorf("row %d: %w", len(seen)+1, err)
		}
		if seen[in.ID] {
			return fmt.Errorf("world %d already consulted", in.ID)
		}
		seen[in.ID] = true
		peers, err := pair(in.ID)
		if err != nil {
			return err
		}
		answer, err := consult(peers[0], peers[1], in.Answer)
		if err != nil {
			return fmt.Errorf("world %d: %w", in.ID, err)
		}
		if err := enc.Encode(row{in.ID, answer}); err != nil {
			return err
		}
	}
	if err := scan.Err(); err != nil {
		return err
	}
	if len(seen) == 0 {
		return errors.New("empty input")
	}
	return nil
}

func main() {
	if err := run(os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
