// Package timingapi defines the bounded operator protocol used by the
// Nectere server and nectere-voice. It carries no graph commands in media.
package timingapi

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"
)

const MaxStepBytes = 8192

type Step struct {
	Kind         string `json:"kind"`
	Continuation string `json:"continuation,omitempty"`
	HoldIfYes    string `json:"hold_if_yes,omitempty"`
	Slot         *int   `json:"slot,omitempty"`
	Data         []byte `json:"data,omitempty"`
	Text         string `json:"text,omitempty"`
	Revision     uint64 `json:"revision,omitempty"`
	Partial      bool   `json:"partial,omitempty"`
}

type Reply struct {
	Continuation string `json:"continuation,omitempty"`
	Status       string `json:"status"`
	Verdict      string `json:"verdict,omitempty"`
	Receipt      uint64 `json:"receipt,omitempty"`
	Revision     uint64 `json:"revision,omitempty"`
	Gaps         uint64 `json:"gaps,omitempty"`
	Dropped      uint64 `json:"dropped,omitempty"`
	PeakBytes    uint64 `json:"peak_bytes,omitempty"`
	Applied      bool   `json:"applied"`
	Checkpoint   bool   `json:"checkpoint"`
	Error        string `json:"error,omitempty"`
}

var errInvalid = errors.New("invalid voice timing step")

// Parse accepts one flat object. Reject duplicate, unknown and misplaced
// fields, including a second kind that would turn a cancel into a finish.
// File input supplies only observations and terminal markers. The CLI adds
// the authorization and continuation independently of the media source.
func Parse(raw []byte, fromFile bool) (Step, error) {
	if len(raw) > MaxStepBytes || !utf8.Valid(raw) || !json.Valid(raw) {
		return Step{}, errInvalid
	}
	var s Step
	var data string
	var partial *bool
	fields := map[string]any{
		"kind": &s.Kind, "slot": &s.Slot, "data": &data,
		"text": &s.Text, "revision": &s.Revision, "partial": &partial,
	}
	if !fromFile {
		fields["hold_if_yes"] = &s.HoldIfYes
		fields["continuation"] = &s.Continuation
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	if tok, err := d.Token(); err != nil || tok != json.Delim('{') {
		return Step{}, errInvalid
	}
	count := 0
	for d.More() {
		tok, err := d.Token()
		key, ok := tok.(string)
		if err != nil || !ok || fields[key] == nil || d.Decode(fields[key]) != nil {
			return Step{}, errInvalid
		}
		delete(fields, key)
		count++
	}
	if s.Kind == "open" {
		if count != 2 || strings.TrimSpace(s.HoldIfYes) == "" {
			return Step{}, errInvalid
		}
		return s, nil
	}
	if !fromFile {
		if s.Continuation == "" {
			return Step{}, errInvalid
		}
		count--
	}
	switch s.Kind {
	case "finish", "cancel":
		if count == 1 {
			return s, nil
		}
	case "caption":
		if partial != nil {
			s.Partial = *partial
			count--
		}
		if count == 3 && s.Revision > 0 && len(s.Text) > 0 && len(s.Text) <= 16 {
			return s, nil
		}
	case "audio", "video", "still":
		if s.Kind == "still" {
			if count != 2 {
				return Step{}, errInvalid
			}
		} else if count != 3 || s.Slot == nil || *s.Slot < 0 || *s.Slot > 1 {
			return Step{}, errInvalid
		}
		size := 64 * 36
		if s.Kind == "audio" {
			size = 2 * 320
		}
		payload, err := base64.StdEncoding.Strict().DecodeString(data)
		if err == nil && len(payload) == size {
			s.Data = payload
			return s, nil
		}
	}
	return Step{}, errInvalid
}
