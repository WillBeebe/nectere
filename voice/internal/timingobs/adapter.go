// Package timingobs converts ada-conversation WAV payloads, caption updates,
// and outward stream events into neutral two-slot timing observation steps for
// Nectere's authenticated POST /api/swarms/{id}/voice-timing protocol.
//
// This package holds zero host authority: Pair, Authorization, HoldGrant,
// VoiceSession signing, FinalYes evaluation, and TurnLoop checkpoints remain
// strictly in github.com/WillBeebe/nectere/v2. No internal Nectere packages
// are imported.
package timingobs

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"

	adacap "github.com/WillBeebe/ada-conversation/capture"
	adaturn "github.com/WillBeebe/ada-conversation/turn"
)

const (
	// SampleRate is the canonical Fari 5 timing audio sample rate (Hz).
	SampleRate = 16000
	// SlotSamples is one 20 ms mono PCM16LE timing block (320 samples).
	SlotSamples = 320
	// SlotBytes is the encoded byte length of one PCM16LE timing block.
	SlotBytes = SlotSamples * 2
	// Slots is the fixed number of audio slots in one timing window.
	Slots = 2
)

var (
	// ErrNonFinalEvent rejects draft, partial, or assistant LLM events on the final path.
	ErrNonFinalEvent = errors.New("timingobs: non-final or non-heard ada-conversation event")
	// ErrInvalidTimingAudio rejects WAV payloads that cannot supply two 20 ms 16 kHz mono slots.
	ErrInvalidTimingAudio = errors.New("timingobs: invalid ada-conversation WAV for two-slot window")
	// ErrInvalidEpoch rejects zero/unbound timing epochs.
	ErrInvalidEpoch = errors.New("timingobs: epoch must be positive")
)

// Step mirrors the neutral client-supplied wire fields of Nectere's
// timingapi.Step (excluding server-assigned continuation and operator hold_if_yes).
// V06 passes these observations over Nectere's public voicecli timing client.
type Step struct {
	Kind     string `json:"kind"`
	Slot     *int   `json:"slot,omitempty"`
	Data     []byte `json:"data,omitempty"`
	Text     string `json:"text,omitempty"`
	Revision uint64 `json:"revision,omitempty"`
	Partial  bool   `json:"partial,omitempty"`
}

// DecodeWAVSlots decodes a canonical PCM16 WAV via ada-conversation/capture,
// resamples to 16 kHz mono if needed, and returns two 20 ms PCM16LE slots
// (640 bytes each).
func DecodeWAVSlots(wav []byte) ([Slots][]byte, error) {
	var out [Slots][]byte
	pcm16, rate, err := adacap.DecodeAndValidateWAVPCM16(wav, adacap.DefaultMaxWAVBytes)
	if err != nil {
		return out, fmt.Errorf("%w: %v", ErrInvalidTimingAudio, err)
	}
	if rate != SampleRate {
		f32 := make([]float32, len(pcm16))
		for i, s := range pcm16 {
			f32[i] = float32(s) / 32768.0
		}
		resampled := adacap.ResampleSinc(f32, rate, SampleRate)
		pcm16 = make([]int16, len(resampled))
		for i, v := range resampled {
			clamped := math.Max(-1.0, math.Min(1.0, float64(v)))
			if clamped < 0 {
				pcm16[i] = int16(math.Round(clamped * 32768.0))
			} else {
				pcm16[i] = int16(math.Round(clamped * 32767.0))
			}
		}
	}
	const needed = Slots * SlotSamples
	if len(pcm16) < needed {
		return out, fmt.Errorf("%w: got %d samples, need at least %d", ErrInvalidTimingAudio, len(pcm16), needed)
	}
	encodeSlot := func(samples []int16) []byte {
		buf := make([]byte, len(samples)*2)
		for i, s := range samples {
			binary.LittleEndian.PutUint16(buf[i*2:], uint16(s))
		}
		return buf
	}
	out[0] = encodeSlot(pcm16[:SlotSamples])
	out[1] = encodeSlot(pcm16[SlotSamples:needed])
	return out, nil
}

// Observer tracks one ada-conversation CaptionWindow for a single timing window
// epoch and produces neutral observation steps without holding any host grant.
type Observer struct {
	mu       sync.Mutex
	epoch    uint64
	window   *adaturn.CaptionWindow
	canceled bool
	finished bool
}

// NewObserver initializes a bounded ada-conversation CaptionWindow for epoch.
func NewObserver(epoch uint64, sessionID, turnID string) (*Observer, error) {
	if epoch == 0 {
		return nil, ErrInvalidEpoch
	}
	if strings.TrimSpace(sessionID) == "" {
		sessionID = adaturn.NewUUID()
	}
	if strings.TrimSpace(turnID) == "" {
		turnID = adaturn.NewUUID()
	}
	win, err := adaturn.NewCaptionWindow(sessionID, turnID, epoch)
	if err != nil {
		return nil, err
	}
	return &Observer{
		epoch:  epoch,
		window: win,
	}, nil
}

// Epoch returns the immutable window epoch bound to this observer.
func (o *Observer) Epoch() uint64 { return o.epoch }

// TelemetrySummary returns the redacted ada-conversation caption summary with
// zero raw caption text or audio samples.
func (o *Observer) TelemetrySummary() adaturn.CaptionSummary {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.window.TelemetrySummary()
}

// HasFinalCaption reports whether a verified final caption has been recorded.
func (o *Observer) HasFinalCaption() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	_, ok := o.window.FinalText()
	return ok
}

// WAVSteps converts wav into two ordered neutral "audio" steps (slots 0 and 1).
func (o *Observer) WAVSteps(wav []byte) ([]Step, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.canceled || o.finished {
		return nil, adaturn.ErrTurnStopped
	}
	decoded, err := DecodeWAVSlots(wav)
	if err != nil {
		return nil, err
	}
	s0, s1 := 0, 1
	return []Step{
		{Kind: "audio", Slot: &s0, Data: decoded[0]},
		{Kind: "audio", Slot: &s1, Data: decoded[1]},
	}, nil
}

// ObserveCaption validates a revisioned partial or final caption against the
// CaptionWindow and returns a neutral "caption" step when accepted.
func (o *Observer) ObserveCaption(update adaturn.CaptionUpdate) (Step, bool, adaturn.CaptionDecision, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.canceled || o.finished {
		return Step{}, false, adaturn.CaptionDecision{}, adaturn.ErrTurnStopped
	}
	if update.Revision <= 0 {
		return Step{}, false, adaturn.CaptionDecision{}, adaturn.ErrInvalidRequest
	}
	if update.Epoch > 0 && update.Epoch != o.epoch {
		return Step{}, false, adaturn.CaptionDecision{Stale: true}, adaturn.ErrStaleEpoch
	}
	dec, err := o.window.Observe(update)
	if err != nil || !dec.Accepted {
		return Step{}, false, dec, err
	}
	return Step{
		Kind:     "caption",
		Revision: uint64(update.Revision),
		Text:     strings.TrimSpace(update.Text),
		Partial:  update.Partial,
	}, true, dec, nil
}

// ObserveHeardEvent accepts ONLY a verified final EventHeard (Final=true,
// IsDraft=false). Drafts, deltas, and assistant phrases fail closed.
func (o *Observer) ObserveHeardEvent(ev adaturn.StreamEvent, revision int) (Step, bool, adaturn.CaptionDecision, error) {
	if ev.Type != adaturn.EventHeard || !ev.Final || ev.IsDraft {
		return Step{}, false, adaturn.CaptionDecision{}, ErrNonFinalEvent
	}
	return o.ObserveCaption(adaturn.CaptionUpdate{
		Epoch:    o.epoch,
		Revision: revision,
		Text:     strings.TrimSpace(ev.Text),
		Partial:  false,
	})
}

// Cancel seals the CaptionWindow and returns the neutral "cancel" step.
func (o *Observer) Cancel() Step {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.canceled = true
	o.window.Cancel()
	return Step{Kind: "cancel"}
}

// FinishStep seals the observer once and returns the neutral "finish" step for
// host-side FinalYes evaluation. The caller MUST NOT retry a lost finish reply.
func (o *Observer) FinishStep() (Step, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.canceled || o.finished {
		return Step{}, adaturn.ErrTurnStopped
	}
	o.finished = true
	return Step{Kind: "finish"}, nil
}
