package timing

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"

	adacap "github.com/WillBeebe/ada-conversation/capture"
	adaturn "github.com/WillBeebe/ada-conversation/turn"
	"github.com/WillBeebe/nectere/v2/internal/conversation/answered"
)

var (
	// ErrNonFinalEvent rejects draft, partial, or assistant LLM events on the final path.
	ErrNonFinalEvent = errors.New("timing: non-final or non-heard ada-conversation event")
	// ErrInvalidTimingAudio rejects WAV payloads that cannot supply two 20 ms 16 kHz mono slots.
	ErrInvalidTimingAudio = errors.New("timing: invalid ada-conversation WAV for two-slot window")
)

// AdaTurnAdapter connects reusable ada-conversation capture/caption/turn
// outputs into a live Fari 5 timing.Pair and Nectere timing.Authorization.
//
// Command authority, swarm/task binding, VoiceSession signing, HoldGrant
// verification, and content-free TurnLoop checkpoints remain strictly in
// Nectere's timing.Authorization.
type AdaTurnAdapter struct {
	mu       sync.Mutex
	pair     *Pair
	auth     *Authorization
	binding  Binding
	window   *adaturn.CaptionWindow
	canceled bool
	applied  bool
}

// NewAdaTurnAdapter binds an ada-conversation CaptionWindow to pair's active
// Binding and optional pre-prepared Nectere Authorization.
func NewAdaTurnAdapter(pair *Pair, auth *Authorization, sessionID, turnID string) (*AdaTurnAdapter, error) {
	if pair == nil {
		return nil, errDenied
	}
	binding := pair.Binding()
	if binding.CallID == "" || binding.Epoch == 0 {
		return nil, errDenied
	}
	if auth != nil && (auth.pair != pair || auth.binding != binding) {
		return nil, errDenied
	}
	if strings.TrimSpace(sessionID) == "" {
		sessionID = adaturn.NewUUID()
	}
	if strings.TrimSpace(turnID) == "" {
		turnID = adaturn.NewUUID()
	}
	win, err := adaturn.NewCaptionWindow(sessionID, turnID, binding.Epoch)
	if err != nil {
		return nil, err
	}
	return &AdaTurnAdapter{
		pair:    pair,
		auth:    auth,
		binding: binding,
		window:  win,
	}, nil
}

// Binding returns the immutable Comlink producer binding for this adapter window.
func (a *AdaTurnAdapter) Binding() Binding {
	return a.binding
}

// TelemetrySummary returns the redacted ada-conversation caption summary with
// zero raw caption text or audio samples.
func (a *AdaTurnAdapter) TelemetrySummary() adaturn.CaptionSummary {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.window.TelemetrySummary()
}

// ObserveWAVSlots decodes a canonical PCM16 WAV via ada-conversation/capture,
// resamples to 16 kHz mono if required, and delivers the two 20 ms timing audio
// slots (320 PCM16LE samples each) over the answered Comlink circuit.
func (a *AdaTurnAdapter) ObserveWAVSlots(wav []byte) (Evidence, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.canceled {
		return Evidence{}, adaturn.ErrTurnStopped
	}
	pcm16, rate, err := adacap.DecodeAndValidateWAVPCM16(wav, adacap.DefaultMaxWAVBytes)
	if err != nil {
		return Evidence{}, fmt.Errorf("%w: %v", ErrInvalidTimingAudio, err)
	}
	if rate != answered.Rate {
		f32 := make([]float32, len(pcm16))
		for i, s := range pcm16 {
			f32[i] = float32(s) / 32768.0
		}
		resampled := adacap.ResampleSinc(f32, rate, answered.Rate)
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
	const needed = slots * answered.Samples
	if len(pcm16) < needed {
		return Evidence{}, fmt.Errorf("%w: got %d samples, need at least %d", ErrInvalidTimingAudio, len(pcm16), needed)
	}

	encodeSlot := func(samples []int16) []byte {
		buf := make([]byte, len(samples)*2)
		for i, s := range samples {
			binary.LittleEndian.PutUint16(buf[i*2:], uint16(s))
		}
		return buf
	}
	if _, err := a.pair.Audio(a.binding, 0, encodeSlot(pcm16[:answered.Samples])); err != nil {
		return Evidence{}, err
	}
	return a.pair.Audio(a.binding, 1, encodeSlot(pcm16[answered.Samples:needed]))
}

// ObserveCaption validates a revisioned partial or final caption against the
// ada-conversation CaptionWindow and forwards accepted cues to the Fari 5
// timing circuit. Partial captions never authorize a hold.
func (a *AdaTurnAdapter) ObserveCaption(update adaturn.CaptionUpdate) (Evidence, adaturn.CaptionDecision, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.canceled {
		return Evidence{}, adaturn.CaptionDecision{}, adaturn.ErrTurnStopped
	}
	if update.Revision <= 0 {
		return Evidence{}, adaturn.CaptionDecision{}, adaturn.ErrInvalidRequest
	}
	if update.Epoch > 0 && update.Epoch != a.binding.Epoch {
		return Evidence{}, adaturn.CaptionDecision{Stale: true}, adaturn.ErrStaleEpoch
	}
	dec, err := a.window.Observe(update)
	if err != nil {
		return Evidence{}, dec, err
	}
	if !dec.Accepted {
		return Evidence{}, dec, nil
	}
	ev, err := a.pair.Caption(a.binding, uint64(update.Revision), strings.TrimSpace(update.Text), update.Partial)
	return ev, dec, err
}

// ObserveHeardEvent accepts ONLY a verified final EventHeard emitted by
// ada-conversation/turn (Final=true, IsDraft=false) and submits its cue to the
// timing window. Drafts, deltas, and assistant phrases fail closed.
func (a *AdaTurnAdapter) ObserveHeardEvent(ev adaturn.StreamEvent, revision int) (Evidence, adaturn.CaptionDecision, error) {
	if ev.Type != adaturn.EventHeard || !ev.Final || ev.IsDraft {
		return Evidence{}, adaturn.CaptionDecision{}, ErrNonFinalEvent
	}
	return a.ObserveCaption(adaturn.CaptionUpdate{
		Epoch:    a.binding.Epoch,
		Revision: revision,
		Text:     strings.TrimSpace(ev.Text),
		Partial:  false,
	})
}

// Cancel seals both the ada-conversation CaptionWindow and the Fari 5 timing
// window so no late final or redelivery can produce a hold effect.
func (a *AdaTurnAdapter) Cancel() (Evidence, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.canceled = true
	a.window.Cancel()
	return a.pair.Cancel()
}

// FinishAndApply closes the timing window and, ONLY when an approved Nectere
// Authorization is attached and the Fari 5 timing program emits a verified
// final "yes", executes the single-use hold and TurnLoop checkpoint.
func (a *AdaTurnAdapter) FinishAndApply(ctx context.Context) (Evidence, bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.canceled {
		return Evidence{}, false, adaturn.ErrTurnStopped
	}
	if a.applied {
		return Evidence{}, false, errDenied
	}
	finalEv, err := a.pair.Finish()
	if err != nil {
		return Evidence{}, false, err
	}
	if !finalEv.FinalYes() {
		return finalEv, false, nil
	}
	if _, ok := a.window.FinalText(); !ok {
		return finalEv, false, errDenied
	}
	if a.auth == nil {
		return finalEv, false, errDenied
	}
	committed, applyErr := a.auth.Apply(ctx, finalEv)
	if committed {
		a.applied = true
	}
	return finalEv, committed, applyErr
}
