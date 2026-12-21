// Command wire passes four synthetic lessons through two independent in-memory
// Fari v1 conversations. Only verified plaintext examples leave the adapter.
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
	"strings"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

const vocabulary = "cogitamus/lessons/v1/2xteach/literal(x:0..7,y:0..7,label:0..2)"

type row struct {
	ID      json.Number  `json:"id"`
	Lessons [4][3]uint16 `json:"lessons"`
}

// Decode dynamically first. JSON into fixed arrays would silently accept
// short/long rows, and null in an integer slot would silently become zero.
func parse(line []byte) (row, error) {
	d := json.NewDecoder(bytes.NewReader(line))
	d.UseNumber()
	if token, err := d.Token(); err != nil || token != json.Delim('{') {
		return row{}, errors.New("expected an object")
	}
	var r row
	var lessons [][]*uint16
	for d.More() {
		key, err := d.Token()
		if err != nil {
			return row{}, err
		}
		switch key {
		case "id":
			value, err := d.Token()
			id, ok := value.(json.Number)
			if err != nil || !ok || r.ID != "" || strings.ContainsAny(string(id), ".Ee") {
				return row{}, errors.New("expected one integer id")
			}
			r.ID = id
		case "lessons":
			if lessons != nil || d.Decode(&lessons) != nil || len(lessons) != 4 {
				return row{}, errors.New("expected four lessons")
			}
		default:
			return row{}, errors.New("unknown field")
		}
	}
	if end, err := d.Token(); err != nil || end != json.Delim('}') ||
		d.Decode(new(any)) != io.EOF || r.ID == "" || lessons == nil {
		return row{}, errors.New("expected one object containing id and lessons")
	}
	for i, triple := range lessons {
		if len(triple) != 3 {
			return row{}, errors.New("expected x, y, label")
		}
		for j, max := range [3]uint16{7, 7, 2} {
			if triple[j] == nil || *triple[j] > max {
				return row{}, fmt.Errorf("lesson %d field %d out of range", i, j)
			}
			r.Lessons[i][j] = *triple[j]
		}
	}
	return r, nil
}

type peers struct {
	keys     [2]nex.Identity
	teachers [2]nex.Public
	listener nex.Public
}

func newPeers() (*peers, error) {
	p := &peers{}
	for i, pub := range []*nex.Public{&p.teachers[0], &p.teachers[1], &p.listener} {
		key, err := nex.NewIdentity()
		if err != nil {
			return nil, err
		}
		*pub, err = key.Public()
		if err != nil {
			return nil, err
		}
		if i < 2 {
			p.keys[i] = key
		}
	}
	return p, nil
}

func (p *peers) stream(line int, id json.Number, slot int) (*fari.Stream, error) {
	// Include the row ordinal so repeated experiment IDs never reuse a circuit.
	call := fmt.Sprintf("cogitamus-%d-%s-%d", line, id, slot)
	return fari.NewV1(call, nex.Hash(vocabulary), p.teachers[slot], p.listener)
}

func (p *peers) transfer(line int, in row) (row, error) {
	out := row{ID: in.ID}
	for slot, teacher := range p.teachers {
		tx, err := p.stream(line, in.ID, slot)
		if err != nil {
			return row{}, err
		}
		rx, err := p.stream(line, in.ID, slot)
		if err != nil {
			return row{}, err
		}
		for turn := 0; turn < 2; turn++ {
			index := slot*2 + turn
			payload := in.Lessons[index][:]
			packet, sent, err := tx.SignAs(teacher.ID(), p.keys[slot], "teach", payload, "")
			if err != nil {
				return row{}, err
			}
			got, err := rx.Open(teacher.ID(), packet)
			if err != nil {
				return row{}, err
			}
			if got.Kind != "teach" || got.ReplyTo != "" || got.Seq != turn+1 || got.Sender != teacher.ID() ||
				got.ID != sent.ID || !slices.Equal(got.Tokens, payload) || tx.Root() != rx.Root() {
				return row{}, errors.New("Fari teacher and listener disagree")
			}
			copy(out.Lessons[index][:], got.Tokens)
		}
	}
	return out, nil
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
		input, err := parse(scan.Bytes())
		if err != nil {
			return fmt.Errorf("row %d: %w", line, err)
		}
		opened, err := p.transfer(line, input)
		if err != nil {
			return fmt.Errorf("row %d: %w", line, err)
		}
		if err := enc.Encode(opened); err != nil {
			return err
		}
	}
	if err := scan.Err(); err != nil {
		return err
	}
	if line == 0 {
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
