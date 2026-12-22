// Command lessonwire transfers four synthetic demonstrations per lesson on
// fresh, in-memory Fari v1 streams. It neither trains a model nor executes work.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

const vocabulary = "beam/lesson/v1/4xteach/2x(slot:501..508,verb:511..512,result:521..522)/each-slot-once"

var offsets = [...]uint16{501, 511, 521, 501, 511, 521}

// Accept numeric 0.0/1.0 from tensor exports, but never null as a zero.
type field uint16

func (f *field) UnmarshalJSON(raw []byte) error {
	x, err := strconv.ParseFloat(string(raw), 64)
	if err != nil || x < 0 || x > 7 || float64(uint16(x)) != x {
		return errors.New("expected an integer in 0..7")
	}
	*f = field(x)
	return nil
}

type lesson [][]field
type request struct {
	Lessons []lesson `json:"lessons"`
}
type response struct {
	Lessons  []lesson `json:"lessons"`
	Verified int      `json:"verified_frames"`
}

func (l lesson) validate() error {
	if len(l) != 4 {
		return errors.New("expected four demonstrations")
	}
	var seen [8]bool
	for _, row := range l {
		if len(row) != 6 {
			return errors.New("expected two slot/verb/result triples per demonstration")
		}
		for _, i := range []int{0, 3} {
			slot := row[i]
			if slot >= 8 || seen[slot] {
				return errors.New("expected each slot in 0..7 exactly once")
			}
			seen[slot] = true
			if row[i+1] > 1 || row[i+2] > 1 {
				return errors.New("expected a binary verb and binary result")
			}
		}
	}
	return nil
}

func transfer(call string, l lesson) (lesson, error) {
	if err := l.validate(); err != nil {
		return nil, err
	}
	teacherKey, err := nex.NewIdentity()
	if err != nil {
		return nil, err
	}
	teacher, err := teacherKey.Public()
	if err != nil {
		return nil, err
	}
	learnerKey, err := nex.NewIdentity()
	if err != nil {
		return nil, err
	}
	learner, err := learnerKey.Public()
	if err != nil {
		return nil, err
	}
	bundle := nex.Hash(vocabulary)
	tx, err := fari.NewV1(call, bundle, teacher, learner)
	if err != nil {
		return nil, err
	}
	rx, err := fari.NewV1(call, bundle, teacher, learner)
	if err != nil {
		return nil, err
	}

	result := make(lesson, len(l))
	for i, row := range l {
		tokens := offsets
		for j, x := range row {
			tokens[j] += uint16(x)
		}
		packet, sent, err := tx.SignAs(teacher.ID(), teacherKey, "teach", tokens[:], "")
		if err != nil {
			return nil, err
		}
		got, err := rx.Open(teacher.ID(), packet)
		if err != nil {
			return nil, err
		}
		if got.Kind != "teach" || got.Sender != teacher.ID() || got.Seq != i+1 ||
			got.ReplyTo != "" || got.ID != sent.ID || !slices.Equal(got.Tokens, tokens[:]) || tx.Root() != rx.Root() {
			return nil, errors.New("Fari replicas disagree")
		}
		result[i] = make([]field, len(got.Tokens))
		for j, token := range got.Tokens {
			result[i][j] = field(token - offsets[j])
		}
	}
	return result, result.validate()
}

func check(r io.Reader) (response, error) {
	var in request
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil {
		return response{}, err
	}
	if dec.Decode(new(any)) != io.EOF || len(in.Lessons) == 0 {
		return response{}, errors.New("expected one nonempty lesson batch")
	}
	out := response{Lessons: make([]lesson, len(in.Lessons))}
	for i, rows := range in.Lessons {
		opened, err := transfer(fmt.Sprintf("lesson-%d", i), rows)
		if err != nil {
			return response{}, fmt.Errorf("lesson %d: %w", i, err)
		}
		out.Lessons[i] = opened
		out.Verified += len(opened)
	}
	return out, nil
}

func main() {
	out, err := check(os.Stdin)
	if err == nil {
		err = json.NewEncoder(os.Stdout).Encode(out)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
