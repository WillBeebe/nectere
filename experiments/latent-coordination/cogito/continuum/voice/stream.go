package voice

import (
	"errors"
	"time"
	"unicode/utf8"
)

const (
	frameBytes    = 640 // 20 ms at 16 kHz mono PCM16
	maxStreams    = 8
	streamTimeout = 90 * time.Second
)

type activeStream struct {
	bytes int
	last  time.Time
}

// Partial is the entire current hypothesis. Text may change until the final
// call. Voiced latches after speech is detected. QuietMS counts trailing
// silence in the supplied audio, excluding any model flush padding.
type Partial struct {
	Text    string `json:"text"`
	Voiced  bool   `json:"voiced"`
	QuietMS int    `json:"quietMS"`
}

// Feed consumes new frames once in order. Supply up to one second per call
// and 60 seconds per ID. Send an empty final block to flush previously sent
// audio. Use a distinct ID per live turn and call Discard on cancellation.
func (e *Engine) Feed(id string, pcm []byte, final bool) (Partial, error) {
	if !validID(id) || (!final && len(pcm) == 0) || len(pcm) > 32000 || len(pcm)%frameBytes != 0 {
		return Partial{}, errors.New("expected stream ID and up to one second of whole 20 ms PCM16 frames")
	}
	res, err := e.call(request{Op: "feed", ID: id, PCM: pcm, Final: final})
	return Partial{Text: res.Text, Voiced: res.Voiced, QuietMS: res.QuietMS}, err
}

func validID(id string) bool { return len(id) > 0 && len(id) <= 128 && utf8.ValidString(id) }

// Discard cancels a turn without recognizing or retaining any further words.
// Calling Discard twice is safe.
func (e *Engine) Discard(id string) error {
	if !validID(id) {
		return errors.New("invalid stream ID")
	}
	_, err := e.call(request{Op: "discard", ID: id})
	return err
}

// prepare runs with the worker slot held. Only the recognizer retains
// acoustic state. Always distinguish continuations from the first block so
// a restarted recognizer cannot silently transcribe half a sentence.
func (e *Engine) prepare(req *request, now time.Time) error {
	state, found := e.streams[req.ID]
	if found && now.Sub(state.last) > streamTimeout {
		return errors.New("audio stream expired")
	}
	if state.bytes+len(req.PCM) > 60*32000 {
		return errors.New("audio stream exceeds one minute")
	}
	for id, s := range e.streams {
		if now.Sub(s.last) > streamTimeout {
			req.Expired = append(req.Expired, id)
			delete(e.streams, id)
		}
	}
	if !found && len(e.streams) >= maxStreams {
		return errors.New("too many concurrent audio streams")
	}
	req.Begin = !found
	if req.Final {
		delete(e.streams, req.ID)
	} else {
		e.streams[req.ID] = activeStream{bytes: state.bytes + len(req.PCM), last: now}
	}
	return nil
}
