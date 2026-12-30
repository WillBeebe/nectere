package driver

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"unicode/utf8"

	adacap "github.com/WillBeebe/ada-conversation/capture"
	adaturn "github.com/WillBeebe/ada-conversation/turn"
	"github.com/WillBeebe/nectere/v2/voicecli"
)

// TurnBridgeConfig configures a client-side TurnBridge wrapping an
// ada-conversation CaptionWindow with an optional Transcriber and
// capture.Detector. All host authority (VoiceSession, Position, Continuation,
// TurnAuthorizer, parsing, and signing) remains in github.com/WillBeebe/nectere/v2.
type TurnBridgeConfig struct {
	SessionID      string
	TurnID         string
	Epoch          uint64
	Transcriber    *Transcriber
	DetectorConfig *adacap.Config
}

// TurnBridgeOutcome summarizes one client-side bridge step (preview, cancel, or
// final) without exposing raw transcript text in telemetry.
type TurnBridgeOutcome struct {
	Kind      string
	Committed bool
	Duplicate bool
	Stale     bool
	Canceled  bool
	Ambiguous bool
	EffectKey string
	Summary   adaturn.CaptionSummary
}

// TurnBridge gates ada-conversation CaptionUpdate, StreamEvent, and capture
// detector events through CaptionWindow and bounded effect-key ledgers,
// delivering all outward observations strictly via voicecli.Callbacks.
type TurnBridge struct {
	mu            sync.Mutex
	sessionID     string
	turnID        string
	epoch         uint64
	window        *adaturn.CaptionWindow
	transcriber   *Transcriber
	detector      *adacap.Detector
	detectorCfg   *adacap.Config
	hasRevision   bool
	maxRevision   int
	previewOpen   bool
	submitting    bool
	finalized     bool
	canceled      bool
	ambiguous     bool
	appliedKeys   *boundedSet
	ambiguousKeys *boundedSet
	canceledKeys  *boundedSet
}

// NewTurnBridge constructs a validated client-side TurnBridge.
func NewTurnBridge(cfg TurnBridgeConfig) (*TurnBridge, error) {
	sid := strings.TrimSpace(cfg.SessionID)
	if sid == "" {
		sid = adaturn.NewUUID()
	}
	if !adaturn.ValidateID(sid) {
		return nil, adaturn.ErrInvalidRequest
	}
	tid := strings.TrimSpace(cfg.TurnID)
	if tid == "" {
		tid = adaturn.NewUUID()
	}
	if !adaturn.ValidateID(tid) {
		return nil, adaturn.ErrInvalidRequest
	}
	epoch := cfg.Epoch
	if epoch == 0 {
		epoch = 1
	}
	win, err := adaturn.NewCaptionWindow(sid, tid, epoch)
	if err != nil {
		return nil, err
	}
	var det *adacap.Detector
	var detCfgCopy *adacap.Config
	if cfg.DetectorConfig != nil {
		c := *cfg.DetectorConfig
		detCfgCopy = &c
		det, err = adacap.NewDetector(c)
		if err != nil {
			return nil, err
		}
	}
	return &TurnBridge{
		sessionID:     sid,
		turnID:        tid,
		epoch:         epoch,
		window:        win,
		transcriber:   cfg.Transcriber,
		detector:      det,
		detectorCfg:   detCfgCopy,
		appliedKeys:   newBoundedSet(DefaultMaxHistory),
		ambiguousKeys: newBoundedSet(DefaultMaxHistory),
		canceledKeys:  newBoundedSet(DefaultMaxHistory),
	}, nil
}

// SessionID returns the bridge session identifier.
func (b *TurnBridge) SessionID() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sessionID
}

// TurnID returns the active bridge turn identifier.
func (b *TurnBridge) TurnID() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.turnID
}

// Epoch returns the active monotonic bridge epoch.
func (b *TurnBridge) Epoch() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.epoch
}

// TurnKey returns the canonical effect deduplication key for a turn revision.
func (b *TurnBridge) TurnKey(turnID string, epoch uint64, revision int) string {
	b.mu.Lock()
	sid := b.sessionID
	b.mu.Unlock()
	return fmt.Sprintf("%s/%s/%d/%d", sid, turnID, epoch, revision)
}

func (b *TurnBridge) turnKeyLocked(turnID string, epoch uint64, revision int) string {
	return fmt.Sprintf("%s/%s/%d/%d", b.sessionID, turnID, epoch, revision)
}

// TelemetrySummary returns the redacted ada-conversation caption summary.
func (b *TurnBridge) TelemetrySummary() adaturn.CaptionSummary {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.window.TelemetrySummary()
}

// ObserveCaption validates an interim (Partial=true) or final (Partial=false)
// caption against the active epoch, revision order, CaptionWindow bounds, and
// terminal/dedup ledgers, delivering accepted updates through cb without
// holding b.mu across callback I/O.
func (b *TurnBridge) ObserveCaption(ctx context.Context, update adaturn.CaptionUpdate, cb voicecli.Callbacks) (TurnBridgeOutcome, error) {
	if ctx == nil {
		return TurnBridgeOutcome{}, fmt.Errorf("%w: nil context", adaturn.ErrInvalidRequest)
	}
	if update.Revision < 0 || len(update.Text) > adaturn.MaxCaptionBytes || !utf8.ValidString(update.Text) || strings.ContainsRune(update.Text, 0) {
		return TurnBridgeOutcome{Summary: b.TelemetrySummary()}, adaturn.ErrInvalidRequest
	}

	b.mu.Lock()
	if update.Epoch != b.epoch {
		out := TurnBridgeOutcome{Stale: true, Summary: b.window.TelemetrySummary()}
		b.mu.Unlock()
		return out, adaturn.ErrStaleEpoch
	}
	key := b.turnKeyLocked(b.turnID, b.epoch, update.Revision)
	if b.submitting {
		out := TurnBridgeOutcome{Duplicate: true, EffectKey: key, Summary: b.window.TelemetrySummary()}
		b.mu.Unlock()
		return out, ErrDuplicateTurnEffect
	}
	if b.ambiguous || b.ambiguousKeys.has(key) {
		out := TurnBridgeOutcome{Ambiguous: true, EffectKey: key, Summary: b.window.TelemetrySummary()}
		b.mu.Unlock()
		return out, voicecli.ErrAmbiguousFinal
	}
	if b.finalized && !b.canceled {
		if update.Partial {
			out := TurnBridgeOutcome{Stale: true, EffectKey: key, Summary: b.window.TelemetrySummary()}
			b.mu.Unlock()
			return out, nil
		}
		out := TurnBridgeOutcome{Duplicate: true, EffectKey: key, Summary: b.window.TelemetrySummary()}
		b.mu.Unlock()
		return out, ErrDuplicateTurnEffect
	}
	if b.canceled || b.canceledKeys.has(key) {
		out := TurnBridgeOutcome{Canceled: true, EffectKey: key, Summary: b.window.TelemetrySummary()}
		b.mu.Unlock()
		return out, adaturn.ErrTurnStopped
	}
	if b.appliedKeys.has(key) {
		out := TurnBridgeOutcome{Duplicate: true, EffectKey: key, Summary: b.window.TelemetrySummary()}
		b.mu.Unlock()
		return out, ErrDuplicateTurnEffect
	}
	if err := ctx.Err(); err != nil {
		out := TurnBridgeOutcome{EffectKey: key, Summary: b.window.TelemetrySummary()}
		b.mu.Unlock()
		return out, err
	}

	if update.Partial {
		if b.hasRevision && update.Revision < b.maxRevision {
			_, _ = b.window.Observe(update)
			out := TurnBridgeOutcome{Stale: true, EffectKey: key, Summary: b.window.TelemetrySummary()}
			b.mu.Unlock()
			return out, nil
		}
		if cb.Preview == nil {
			out := TurnBridgeOutcome{EffectKey: key, Summary: b.window.TelemetrySummary()}
			b.mu.Unlock()
			return out, errors.New("driver: missing Preview callback")
		}
		b.submitting = true
		epoch := b.epoch
		b.mu.Unlock()

		previewDone := false
		defer func() {
			if !previewDone {
				b.mu.Lock()
				b.submitting = false
				b.mu.Unlock()
			}
		}()

		callErr := cb.Preview(ctx, update.Text)

		b.mu.Lock()
		previewDone = true
		defer b.mu.Unlock()
		b.submitting = false
		if callErr != nil {
			return TurnBridgeOutcome{EffectKey: key, Summary: b.window.TelemetrySummary()}, callErr
		}
		if epoch != b.epoch {
			return TurnBridgeOutcome{Stale: true, EffectKey: key, Summary: b.window.TelemetrySummary()}, adaturn.ErrStaleEpoch
		}
		if _, obsErr := b.window.Observe(update); obsErr != nil {
			return TurnBridgeOutcome{EffectKey: key, Summary: b.window.TelemetrySummary()}, obsErr
		}
		b.hasRevision = true
		if update.Revision > b.maxRevision {
			b.maxRevision = update.Revision
		}
		b.previewOpen = true
		return TurnBridgeOutcome{
			Kind:      "part",
			EffectKey: key,
			Summary:   b.window.TelemetrySummary(),
		}, nil
	}

	// Final caption path.
	if b.hasRevision && update.Revision < b.maxRevision {
		_, _ = b.window.Observe(update)
		out := TurnBridgeOutcome{Stale: true, EffectKey: key, Summary: b.window.TelemetrySummary()}
		b.mu.Unlock()
		return out, adaturn.ErrStaleRevision
	}
	trimmed := strings.TrimSpace(update.Text)
	if trimmed == "" {
		out := TurnBridgeOutcome{EffectKey: key, Summary: b.window.TelemetrySummary()}
		b.mu.Unlock()
		return out, adaturn.ErrEmptyTranscript
	}
	if cb.Final == nil {
		out := TurnBridgeOutcome{EffectKey: key, Summary: b.window.TelemetrySummary()}
		b.mu.Unlock()
		return out, errors.New("driver: missing Final callback")
	}
	b.submitting = true
	b.mu.Unlock()

	completed := false
	defer func() {
		if completed {
			return
		}
		b.mu.Lock()
		b.submitting = false
		b.ambiguous = true
		b.finalized = true
		b.ambiguousKeys.add(key)
		b.mu.Unlock()
	}()

	callErr := cb.Final(ctx, trimmed)

	b.mu.Lock()
	completed = true
	defer b.mu.Unlock()
	b.submitting = false
	if callErr != nil {
		b.ambiguous = true
		b.finalized = true
		b.ambiguousKeys.add(key)
		return TurnBridgeOutcome{
			Ambiguous: true,
			EffectKey: key,
			Summary:   b.window.TelemetrySummary(),
		}, callErr
	}
	if _, obsErr := b.window.Observe(update); obsErr != nil {
		// The host callback already succeeded; still seal this turn as committed
		// so retries cannot produce a duplicate effect.
		b.appliedKeys.add(key)
		b.finalized = true
		b.previewOpen = false
		return TurnBridgeOutcome{
			Kind:      "final",
			Committed: true,
			EffectKey: key,
			Summary:   b.window.TelemetrySummary(),
		}, obsErr
	}
	b.hasRevision = true
	if update.Revision > b.maxRevision {
		b.maxRevision = update.Revision
	}
	b.appliedKeys.add(key)
	b.finalized = true
	b.previewOpen = false
	return TurnBridgeOutcome{
		Kind:      "final",
		Committed: true,
		EffectKey: key,
		Summary:   b.window.TelemetrySummary(),
	}, nil
}

// ObserveStreamEvent accepts ONLY EventHeard with Final=true && !IsDraft.
// Assistant delta/phrase outputs and draft/non-final events fail closed with
// voicecli.ErrNonFinalEvent.
func (b *TurnBridge) ObserveStreamEvent(ctx context.Context, ev adaturn.StreamEvent, cb voicecli.Callbacks) (TurnBridgeOutcome, error) {
	if ev.Type != adaturn.EventHeard || !ev.Final || ev.IsDraft {
		return TurnBridgeOutcome{Summary: b.TelemetrySummary()}, voicecli.ErrNonFinalEvent
	}
	return b.ObserveCaption(ctx, adaturn.CaptionUpdate{
		Epoch:    b.Epoch(),
		Revision: ev.Revision,
		Text:     ev.Text,
		Partial:  false,
	}, cb)
}

// SubmitAudioTurn transcribes wav via the configured Transcriber and delivers
// the verified transcript through ObserveCaption.
func (b *TurnBridge) SubmitAudioTurn(ctx context.Context, wav []byte, revision int, partial bool, hint string, cb voicecli.Callbacks) (TurnBridgeOutcome, error) {
	return b.submitAudioTurn(ctx, 0, wav, revision, partial, hint, cb)
}

func (b *TurnBridge) submitAudioTurn(ctx context.Context, boundEpoch uint64, wav []byte, revision int, partial bool, hint string, cb voicecli.Callbacks) (TurnBridgeOutcome, error) {
	b.mu.Lock()
	if boundEpoch != 0 && boundEpoch != b.epoch {
		out := TurnBridgeOutcome{Stale: true, Summary: b.window.TelemetrySummary()}
		b.mu.Unlock()
		return out, adaturn.ErrStaleEpoch
	}
	tr := b.transcriber
	epoch := b.epoch
	b.mu.Unlock()
	if tr == nil {
		return TurnBridgeOutcome{}, errors.New("driver: transcriber not configured")
	}
	res, _, err := tr.Transcribe(ctx, wav, "", hint)
	if err != nil {
		return TurnBridgeOutcome{}, err
	}
	return b.ObserveCaption(ctx, adaturn.CaptionUpdate{
		Epoch:    epoch,
		Revision: revision,
		Text:     res.Text,
		Partial:  partial,
	}, cb)
}

// ProcessCaptureChunk feeds 16 kHz mono float32 samples into the configured
// capture.Detector and routes emitted preview, revoke, and final events through
// cb.
func (b *TurnBridge) ProcessCaptureChunk(ctx context.Context, chunk []float32, hint string, cb voicecli.Callbacks) ([]TurnBridgeOutcome, error) {
	b.mu.Lock()
	if b.detector == nil {
		b.mu.Unlock()
		return nil, errors.New("driver: capture detector not configured")
	}
	epoch := b.epoch
	events, err := b.detector.ProcessChunk(chunk)
	b.mu.Unlock()
	if err != nil {
		return nil, err
	}
	var outcomes []TurnBridgeOutcome
	for _, ev := range events {
		switch ev.Kind {
		case adacap.EventPreview:
			out, err := b.submitAudioTurn(ctx, epoch, ev.WAV, ev.Revision, true, hint, cb)
			if err != nil {
				return outcomes, err
			}
			outcomes = append(outcomes, out)
		case adacap.EventRevoke:
			out, err := b.discardPreview(ctx, epoch, cb)
			if err != nil {
				return outcomes, err
			}
			outcomes = append(outcomes, out)
		case adacap.EventFinal:
			out, err := b.submitAudioTurn(ctx, epoch, ev.WAV, ev.Revision, false, hint, cb)
			if err != nil {
				return outcomes, err
			}
			outcomes = append(outcomes, out)
		}
	}
	return outcomes, nil
}

// DiscardPreview cancels an open preview draft while keeping the turn open for
// a higher-revision preview or final. It never cancels an already-committed or
// ambiguous turn.
func (b *TurnBridge) DiscardPreview(ctx context.Context, cb voicecli.Callbacks) (TurnBridgeOutcome, error) {
	return b.discardPreview(ctx, 0, cb)
}

func (b *TurnBridge) discardPreview(ctx context.Context, boundEpoch uint64, cb voicecli.Callbacks) (TurnBridgeOutcome, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	b.mu.Lock()
	if boundEpoch != 0 && boundEpoch != b.epoch {
		out := TurnBridgeOutcome{Stale: true, Summary: b.window.TelemetrySummary()}
		b.mu.Unlock()
		return out, adaturn.ErrStaleEpoch
	}
	if b.submitting {
		out := TurnBridgeOutcome{Duplicate: true, Summary: b.window.TelemetrySummary()}
		b.mu.Unlock()
		return out, ErrDuplicateTurnEffect
	}
	if b.ambiguous {
		out := TurnBridgeOutcome{Ambiguous: true, Summary: b.window.TelemetrySummary()}
		b.mu.Unlock()
		return out, voicecli.ErrAmbiguousFinal
	}
	if b.finalized && !b.canceled {
		out := TurnBridgeOutcome{Duplicate: true, Summary: b.window.TelemetrySummary()}
		b.mu.Unlock()
		return out, ErrDuplicateTurnEffect
	}
	if b.canceled && !b.previewOpen {
		out := TurnBridgeOutcome{Canceled: true, Summary: b.window.TelemetrySummary()}
		b.mu.Unlock()
		return out, adaturn.ErrTurnStopped
	}
	if !b.previewOpen {
		out := TurnBridgeOutcome{Kind: "cancel", Summary: b.window.TelemetrySummary()}
		b.mu.Unlock()
		return out, nil
	}
	if cb.Cancel == nil {
		b.previewOpen = false
		out := TurnBridgeOutcome{Kind: "cancel", Summary: b.window.TelemetrySummary()}
		b.mu.Unlock()
		return out, nil
	}
	b.submitting = true
	b.mu.Unlock()

	cancelDone := false
	defer func() {
		if !cancelDone {
			b.mu.Lock()
			b.submitting = false
			b.mu.Unlock()
		}
	}()

	callErr := cb.Cancel(ctx)

	b.mu.Lock()
	cancelDone = true
	defer b.mu.Unlock()
	b.submitting = false
	if callErr != nil {
		return TurnBridgeOutcome{Summary: b.window.TelemetrySummary()}, callErr
	}
	b.previewOpen = false
	return TurnBridgeOutcome{Kind: "cancel", Summary: b.window.TelemetrySummary()}, nil
}

// CancelTurn permanently cancels the active turn window and clears any open
// preview via cb.Cancel. Already-committed or ambiguous turns fail closed
// without flipping canceled state.
func (b *TurnBridge) CancelTurn(ctx context.Context, cb voicecli.Callbacks) (TurnBridgeOutcome, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	b.mu.Lock()
	if b.submitting {
		out := TurnBridgeOutcome{Duplicate: true, Summary: b.window.TelemetrySummary()}
		b.mu.Unlock()
		return out, ErrDuplicateTurnEffect
	}
	if b.ambiguous {
		out := TurnBridgeOutcome{Ambiguous: true, Summary: b.window.TelemetrySummary()}
		b.mu.Unlock()
		return out, voicecli.ErrAmbiguousFinal
	}
	if b.finalized && !b.canceled {
		out := TurnBridgeOutcome{Duplicate: true, Summary: b.window.TelemetrySummary()}
		b.mu.Unlock()
		return out, ErrDuplicateTurnEffect
	}
	alreadyCanceled := b.canceled
	hadPreview := b.previewOpen
	b.canceled = true
	b.window.Cancel()
	if b.hasRevision {
		b.canceledKeys.add(b.turnKeyLocked(b.turnID, b.epoch, b.maxRevision))
	}
	if (alreadyCanceled && !hadPreview) || cb.Cancel == nil {
		b.previewOpen = false
		out := TurnBridgeOutcome{Kind: "cancel", Canceled: true, Summary: b.window.TelemetrySummary()}
		b.mu.Unlock()
		return out, nil
	}
	b.submitting = true
	b.mu.Unlock()

	cancelDone := false
	defer func() {
		if !cancelDone {
			b.mu.Lock()
			b.submitting = false
			b.mu.Unlock()
		}
	}()

	callErr := cb.Cancel(ctx)

	b.mu.Lock()
	cancelDone = true
	defer b.mu.Unlock()
	b.submitting = false
	if callErr != nil {
		// Preserve previewOpen so a subsequent CancelTurn or ResetTurn can retry cleanup.
		return TurnBridgeOutcome{Canceled: true, Summary: b.window.TelemetrySummary()}, callErr
	}
	b.previewOpen = false
	return TurnBridgeOutcome{Kind: "cancel", Canceled: true, Summary: b.window.TelemetrySummary()}, nil
}

// ResetTurn validates nextEpoch and nextTurnID before mutating state, safely
// closes any open preview (or clears an ambiguous-final multi-utterance guard)
// via cb.Cancel, and advances the bridge to a fresh CaptionWindow and Detector
// while retaining the bounded effect-key ledgers.
func (b *TurnBridge) ResetTurn(ctx context.Context, nextEpoch uint64, nextTurnID string, cb voicecli.Callbacks) error {
	if ctx == nil {
		ctx = context.Background()
	}
	tid := strings.TrimSpace(nextTurnID)
	if tid == "" {
		tid = adaturn.NewUUID()
	}
	if !adaturn.ValidateID(tid) {
		return adaturn.ErrInvalidRequest
	}

	b.mu.Lock()
	if b.submitting {
		b.mu.Unlock()
		return ErrDuplicateTurnEffect
	}
	if nextEpoch <= b.epoch {
		b.mu.Unlock()
		return adaturn.ErrStaleEpoch
	}
	var newDet *adacap.Detector
	if b.detectorCfg != nil {
		var err error
		newDet, err = adacap.NewDetector(*b.detectorCfg)
		if err != nil {
			b.mu.Unlock()
			return err
		}
	}
	if b.previewOpen && cb.Cancel == nil {
		b.mu.Unlock()
		return errors.New("driver: missing Cancel callback to close open preview")
	}
	origEpoch := b.epoch
	origTurnID := b.turnID
	needCancel := (b.previewOpen || b.ambiguous) && cb.Cancel != nil
	if needCancel {
		b.submitting = true
		b.mu.Unlock()
		resetCancelDone := false
		defer func() {
			if !resetCancelDone {
				b.mu.Lock()
				b.submitting = false
				b.mu.Unlock()
			}
		}()
		callErr := cb.Cancel(ctx)
		b.mu.Lock()
		resetCancelDone = true
		b.submitting = false
		if callErr != nil {
			b.mu.Unlock()
			return callErr
		}
		b.previewOpen = false
		if b.epoch != origEpoch || b.turnID != origTurnID || nextEpoch <= b.epoch {
			b.mu.Unlock()
			return adaturn.ErrStaleEpoch
		}
	}
	defer b.mu.Unlock()

	if err := b.window.Reset(nextEpoch, tid); err != nil {
		return err
	}
	b.epoch = nextEpoch
	b.turnID = tid
	b.detector = newDet
	b.hasRevision = false
	b.maxRevision = 0
	b.previewOpen = false
	b.finalized = false
	b.canceled = false
	b.ambiguous = false
	return nil
}
