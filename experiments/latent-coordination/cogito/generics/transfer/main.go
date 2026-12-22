// Command transfer signs one path ID per fresh in-memory Fari v1 call.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

// See induce.py PROGRAMS. The peers pre-agree the role order independently of the lesson.
const vocabulary = "cogitamus/follow/v1/teach/path-id:zero-based;length:1..4;roles:0,1,2,3;order:length-then-lexicographic"
const programs = 4 + 16 + 64 + 256

type peers struct {
	key               nex.Identity
	teacher, listener nex.Public
}

type result struct {
	Index uint16 `json:"index"`
	Bytes int    `json:"bytes"`
}

func newPeers() (*peers, error) {
	p := new(peers)
	for _, pub := range []*nex.Public{&p.teacher, &p.listener} {
		key, err := nex.NewIdentity()
		if err != nil {
			return nil, err
		}
		*pub, err = key.Public()
		if err != nil {
			return nil, err
		}
		if pub == &p.teacher {
			p.key = key
		}
	}
	return p, nil
}

func (p *peers) stream(line int) (*fari.Stream, error) {
	return fari.NewV1(fmt.Sprintf("teach-path-%d", line), nex.Hash(vocabulary), p.teacher, p.listener)
}

func (p *peers) transfer(line int, index uint16) (result, error) {
	if index >= programs {
		return result{}, errors.New("path index outside 0..339")
	}
	tx, err := p.stream(line)
	if err != nil {
		return result{}, err
	}
	rx, err := p.stream(line)
	if err != nil {
		return result{}, err
	}
	sender := p.teacher.ID()
	packet, sent, err := tx.SignAs(sender, p.key, "teach", []uint16{index}, "")
	if err != nil {
		return result{}, err
	}
	got, err := rx.Open(sender, packet)
	if err != nil {
		return result{}, err
	}
	if got.Seq != 1 || got.Kind != "teach" || got.Sender != sender || got.ReplyTo != "" ||
		got.ID != sent.ID || len(got.Tokens) != 1 || got.Tokens[0] != index || tx.Root() != rx.Root() {
		return result{}, errors.New("path lesson verification mismatch")
	}
	return result{Index: got.Tokens[0], Bytes: len(packet)}, nil
}

func run(in io.Reader, out io.Writer) error {
	p, err := newPeers()
	if err != nil {
		return err
	}
	scan, enc := bufio.NewScanner(in), json.NewEncoder(out)
	line := 0
	for scan.Scan() {
		line++
		var index *uint16
		if json.Unmarshal(scan.Bytes(), &index) != nil || index == nil {
			return fmt.Errorf("line %d: expected an integer 0..339", line)
		}
		row, err := p.transfer(line, *index)
		if err != nil {
			return fmt.Errorf("line %d: %w", line, err)
		}
		if err := enc.Encode(row); err != nil {
			return err
		}
	}
	if err := scan.Err(); err != nil {
		return err
	}
	if line == 0 {
		return errors.New("expected at least one path index")
	}
	return nil
}

func main() {
	if err := run(os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
