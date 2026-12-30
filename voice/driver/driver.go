package driver

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"runtime"
	"strings"
	"sync"

	adacap "github.com/WillBeebe/ada-conversation/capture"
	adaturn "github.com/WillBeebe/ada-conversation/turn"
	"github.com/WillBeebe/nectere/v2/voicecli"
)

// Driver implements voicecli.Driver for the optional enhanced nectere/voice
// module. When Engine is nil, Driver uses Nectere's shared loopback HTTP wire
// client (voicecli.AskLoopback) with ConversationURL and ConversationToken.
type Driver struct {
	Engine     *adaturn.Engine
	HTTPClient *http.Client
}

// New returns a default loopback-HTTP Driver for cmd/nectere-voice.
func New() *Driver {
	return &Driver{}
}

// Validate checks adapter-specific configuration (capture arm, speculation
// opt-in, and when Engine is nil, loopback URL and non-empty bearer token)
// before voicecli seeds a swarm, opens a device, or touches the network.
func (d *Driver) Validate(cfg voicecli.AdapterConfig) error {
	arm := adacap.Arm(strings.TrimSpace(cfg.Arm))
	if arm == "" {
		arm = adacap.ArmS0
	}
	if !adacap.ValidArm(arm) {
		return fmt.Errorf("invalid -ada-conv-arm %q", cfg.Arm)
	}
	if arm != adacap.ArmS0 && !cfg.Speculation {
		return fmt.Errorf("non-S0 arm %q requires -ada-conv-speculation=true", arm)
	}
	if d == nil || d.Engine == nil {
		if _, err := ValidateURL(cfg.ConversationURL); err != nil {
			return err
		}
		if strings.TrimSpace(cfg.ConversationToken) == "" {
			return fmt.Errorf("%w: -ada-conv-token required for loopback HTTP transport", voicecli.ErrInvalidTransport)
		}
	}
	return nil
}

// RunWAV processes a single read-only WAV payload and delivers observations
// strictly through cb.
func (d *Driver) RunWAV(ctx context.Context, cfg voicecli.AdapterConfig, wav []byte, cb voicecli.Callbacks) error {
	var eng *adaturn.Engine
	var hc *http.Client
	if d != nil {
		eng = d.Engine
		hc = d.HTTPClient
	}
	sess, err := NewSession(cfg, eng, hc)
	if err != nil {
		return err
	}
	return sess.SendWAV(ctx, "", 1, wav, cb)
}

// RunMic runs continuous 16 kHz mono PCM microphone capture via ffmpeg and
// delivers observations strictly through cb, writing token-scrubbed diagnostics
// to errOut.
func (d *Driver) RunMic(ctx context.Context, cfg voicecli.AdapterConfig, errOut io.Writer, cb voicecli.Callbacks) error {
	if ctx == nil {
		return fmt.Errorf("%w: nil context", voicecli.ErrInvalidTransport)
	}
	if errOut == nil {
		errOut = io.Discard
	}
	var eng *adaturn.Engine
	var hc *http.Client
	if d != nil {
		eng = d.Engine
		hc = d.HTTPClient
	}
	sess, err := NewSession(cfg, eng, hc)
	if err != nil {
		return err
	}
	ffmpegPath, err := exec.LookPath("ffmpeg")
	if err != nil {
		return fmt.Errorf("ffmpeg not found in PATH (install ffmpeg or use -stdin / -wav): %w", err)
	}
	inputFmt := cfg.InputFormat
	device := cfg.Device
	if inputFmt == "" {
		switch runtime.GOOS {
		case "darwin":
			inputFmt = "avfoundation"
			if device == "default" {
				device = ":0"
			}
		case "linux":
			inputFmt = "pulse"
		default:
			return fmt.Errorf("specify -format and -device for OS %s", runtime.GOOS)
		}
	}
	args := []string{
		"-hide_banner", "-loglevel", "error",
		"-f", inputFmt, "-i", device,
		"-ac", "1", "-ar", "16000", "-f", "s16le", "pipe:1",
	}
	cmd := exec.CommandContext(ctx, ffmpegPath, args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	cmd.Stderr = errOut
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start ffmpeg (%s %s): %w", inputFmt, device, err)
	}
	defer func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		_ = cmd.Wait()
	}()

	return sess.StreamPCM(ctx, stdout, errOut, cb)
}

// Session manages client-side ada-conversation capture detection, bounded
// CaptionWindow gating, and bounded turn-ID deduplication/recovery for
// nectere-voice. All Nectere delivery flows strictly through voicecli.Callbacks;
// Session never holds Nectere credentials, target swarm IDs, or draft IDs.
type Session struct {
	mu              sync.Mutex
	cfg             voicecli.AdapterConfig
	transcriber     *Transcriber
	detector        *adacap.Detector
	sessionID       string
	turnID          string
	epoch           uint64
	window          *adaturn.CaptionWindow
	previewOpen     bool
	inFlightTurns   map[string]struct{}
	submittingTurns map[string]struct{}
	committedTurns  *boundedSet
	ambiguousTurns  *boundedSet
	canceledTurns   *boundedSet
}

func newDetectorFromConfig(cfg voicecli.AdapterConfig) (*adacap.Detector, error) {
	arm := adacap.Arm(strings.TrimSpace(cfg.Arm))
	if arm == "" {
		arm = adacap.ArmS0
	}
	thresh := float32(cfg.Threshold)
	if thresh <= 0 {
		thresh = adacap.DefaultVoiceThreshold
	}
	gateMS := cfg.SilenceMs
	if gateMS <= 0 {
		gateMS = adacap.EndpointGateMS
	}
	return adacap.NewDetector(adacap.Config{
		SampleRate:        adacap.CanonicalSampleRate,
		Arm:               arm,
		Mode:              adacap.CaptureModeWorklet,
		Enabled:           cfg.Speculation,
		Consented:         cfg.Speculation,
		SourceMic:         true,
		PrivateRoute:      true,
		BackendCompatible: true,
		VoiceThreshold:    thresh,
		EndpointGateMS:    gateMS,
	})
}

// NewSession validates cfg via voicecli.ResolveAdapterMode and constructs a
// Session with a fresh detector, CaptionWindow, and bounded turn ledgers.
// Empty Mode or Rollback=true yields a legacy-mode Session without contacting
// or validating ada-conversation transport fields.
func NewSession(cfg voicecli.AdapterConfig, eng *adaturn.Engine, hc *http.Client) (*Session, error) {
	mode, err := voicecli.ResolveAdapterMode(cfg, &Driver{Engine: eng, HTTPClient: hc})
	if err != nil {
		return nil, err
	}
	detCfg := cfg
	if mode == voicecli.AdapterModeLegacy {
		// Rollback ignores potentially invalid adapter-specific arm flags.
		detCfg.Arm = string(adacap.ArmS0)
		detCfg.Speculation = false
	}
	det, err := newDetectorFromConfig(detCfg)
	if err != nil {
		return nil, err
	}
	sid := adaturn.NewUUID()
	tid := adaturn.NewUUID()
	win, err := adaturn.NewCaptionWindow(sid, tid, 1)
	if err != nil {
		return nil, err
	}
	tr := NewTranscriber(TranscriberConfig{
		Mode:              mode,
		Rollback:          cfg.Rollback || mode == voicecli.AdapterModeLegacy,
		FallbackToLegacy:  cfg.FallbackToLegacy,
		ConversationURL:   cfg.ConversationURL,
		ConversationToken: cfg.ConversationToken,
		Engine:            eng,
		HTTPClient:        hc,
	})
	return &Session{
		cfg:             cfg,
		transcriber:     tr,
		detector:        det,
		sessionID:       sid,
		turnID:          tid,
		epoch:           1,
		window:          win,
		inFlightTurns:   make(map[string]struct{}),
		submittingTurns: make(map[string]struct{}),
		committedTurns:  newBoundedSet(DefaultMaxHistory),
		ambiguousTurns:  newBoundedSet(DefaultMaxHistory),
		canceledTurns:   newBoundedSet(DefaultMaxHistory),
	}, nil
}

// TurnID returns the active client turn identifier.
func (s *Session) TurnID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.turnID
}

// Epoch returns the active monotonic client turn epoch.
func (s *Session) Epoch() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.epoch
}

// RollbackToLegacy switches this Session into legacy fallback mode so later
// turns bypass ada-conversation and upload via Callbacks.FallbackWAV.
func (s *Session) RollbackToLegacy() {
	s.mu.Lock()
	s.cfg.Rollback = true
	s.transcriber.UseLegacy()
	s.mu.Unlock()
}

// UsingLegacy reports whether this Session currently operates in legacy mode.
func (s *Session) UsingLegacy() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cfg.Rollback || !s.transcriber.UsingAdaConversation()
}

func (s *Session) resetTurnLocked() error {
	detCfg := s.cfg
	if s.cfg.Rollback || !s.transcriber.UsingAdaConversation() {
		detCfg.Arm = string(adacap.ArmS0)
		detCfg.Speculation = false
	}
	det, err := newDetectorFromConfig(detCfg)
	if err != nil {
		return err
	}
	nextEpoch := s.epoch + 1
	nextTurnID := adaturn.NewUUID()
	if err := s.window.Reset(nextEpoch, nextTurnID); err != nil {
		return err
	}
	s.detector = det
	s.epoch = nextEpoch
	s.turnID = nextTurnID
	s.previewOpen = false
	return nil
}

// SendWAV transcribes wav (or delegates to cb.FallbackWAV in legacy mode or on
// explicit availability-only fallback) and delivers the verified final through
// cb.Final. Duplicate, ambiguous, and canceled turn IDs fail closed with zero
// extra callback invocations.
func (s *Session) SendWAV(ctx context.Context, turnID string, revision int, wav []byte, cb voicecli.Callbacks) error {
	return s.sendWAV(ctx, turnID, 0, revision, wav, cb)
}

func (s *Session) sendWAV(ctx context.Context, turnID string, boundEpoch uint64, revision int, wav []byte, cb voicecli.Callbacks) error {
	if ctx == nil {
		return fmt.Errorf("%w: nil context", voicecli.ErrInvalidTransport)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	if boundEpoch != 0 && boundEpoch != s.epoch {
		s.mu.Unlock()
		return adaturn.ErrStaleEpoch
	}
	tid := strings.TrimSpace(turnID)
	if tid == "" {
		tid = s.turnID
	}
	if err := s.checkTurnWritableLocked(tid); err != nil {
		s.mu.Unlock()
		return err
	}
	s.inFlightTurns[tid] = struct{}{}
	useLegacy := s.cfg.Rollback || !s.transcriber.UsingAdaConversation()
	fallbackOK := s.cfg.FallbackToLegacy
	epoch := s.epoch
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		delete(s.inFlightTurns, tid)
		delete(s.submittingTurns, tid)
		s.mu.Unlock()
	}()

	if useLegacy {
		return s.submitFallbackWAV(ctx, tid, epoch, wav, cb, ErrEngineUnavailable)
	}

	tr, allowFallback, err := s.transcriber.Transcribe(ctx, wav, "", "")
	if err != nil {
		if fallbackOK && allowFallback && ctx.Err() == nil && cb.FallbackWAV != nil {
			return s.submitFallbackWAV(ctx, tid, epoch, wav, cb, err)
		}
		return err
	}

	s.mu.Lock()
	if err := ctx.Err(); err != nil {
		s.mu.Unlock()
		return err
	}
	if err := s.checkTurnTerminalLocked(tid); err != nil {
		s.mu.Unlock()
		return err
	}
	if epoch != s.epoch {
		s.mu.Unlock()
		return adaturn.ErrStaleEpoch
	}
	if cb.Final == nil {
		s.mu.Unlock()
		return errors.New("driver: missing Final callback")
	}
	dec, obsErr := s.window.Observe(adaturn.CaptionUpdate{
		Epoch:    epoch,
		Revision: revision,
		Text:     tr.Text,
		Partial:  false,
	})
	if obsErr != nil {
		s.mu.Unlock()
		return obsErr
	}
	if !dec.CommittedFinal {
		s.mu.Unlock()
		return voicecli.ErrNonFinalEvent
	}
	s.submittingTurns[tid] = struct{}{}
	s.mu.Unlock()

	finalReturned := false
	defer func() {
		if !finalReturned {
			s.mu.Lock()
			s.ambiguousTurns.add(tid)
			s.mu.Unlock()
		}
	}()

	err = cb.Final(ctx, dec.Text)
	finalReturned = true
	if err != nil {
		s.mu.Lock()
		s.ambiguousTurns.add(tid)
		s.mu.Unlock()
		return err
	}

	s.mu.Lock()
	s.ambiguousTurns.remove(tid)
	s.canceledTurns.remove(tid)
	s.committedTurns.add(tid)
	if epoch == s.epoch {
		s.previewOpen = false
	}
	s.mu.Unlock()
	return nil
}

func (s *Session) submitFallbackWAV(ctx context.Context, tid string, epoch uint64, wav []byte, cb voicecli.Callbacks, origErr error) error {
	if cb.FallbackWAV == nil {
		return origErr
	}
	s.mu.Lock()
	if err := ctx.Err(); err != nil {
		s.mu.Unlock()
		return err
	}
	if err := s.checkTurnTerminalLocked(tid); err != nil {
		s.mu.Unlock()
		return err
	}
	if epoch != s.epoch {
		s.mu.Unlock()
		return adaturn.ErrStaleEpoch
	}
	s.submittingTurns[tid] = struct{}{}
	s.mu.Unlock()

	fallbackReturned := false
	defer func() {
		if !fallbackReturned {
			s.mu.Lock()
			s.ambiguousTurns.add(tid)
			s.mu.Unlock()
		}
	}()

	err := cb.FallbackWAV(ctx, wav)
	fallbackReturned = true
	if err != nil {
		s.mu.Lock()
		if !errors.Is(err, voicecli.ErrFallbackNotPermitted) && !errors.Is(err, voicecli.ErrUtteranceCanceled) && !errors.Is(err, voicecli.ErrAlreadyCommitted) {
			s.ambiguousTurns.add(tid)
		}
		s.mu.Unlock()
		return err
	}
	s.mu.Lock()
	s.ambiguousTurns.remove(tid)
	s.canceledTurns.remove(tid)
	s.committedTurns.add(tid)
	if epoch == s.epoch {
		s.previewOpen = false
	}
	s.mu.Unlock()
	return nil
}

func (s *Session) checkTurnTerminalLocked(tid string) error {
	if s.committedTurns.has(tid) {
		return ErrDuplicateTurnEffect
	}
	if s.ambiguousTurns.has(tid) {
		return voicecli.ErrAmbiguousFinal
	}
	if s.canceledTurns.has(tid) {
		return adaturn.ErrTurnStopped
	}
	return nil
}

func (s *Session) checkTurnWritableLocked(tid string) error {
	if err := s.checkTurnTerminalLocked(tid); err != nil {
		return err
	}
	if _, busy := s.inFlightTurns[tid]; busy {
		return ErrDuplicateTurnEffect
	}
	return nil
}

// CancelTurn cancels the active turn window and clears any open draft / latches
// terminal cancel via cb.Cancel. It preserves already-committed or ambiguous
// terminal states instead of overwriting them as cleanly canceled.
func (s *Session) CancelTurn(ctx context.Context, cb voicecli.Callbacks) error {
	_, _, err := s.cancelTurn(ctx, cb)
	return err
}

func (s *Session) cancelTurn(ctx context.Context, cb voicecli.Callbacks) (string, uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	tid := s.turnID
	epoch := s.epoch
	if s.committedTurns.has(tid) {
		s.mu.Unlock()
		return tid, epoch, ErrDuplicateTurnEffect
	}
	_, submitting := s.submittingTurns[tid]
	wasAmbiguous := s.ambiguousTurns.has(tid)
	s.window.Cancel()
	if wasAmbiguous || submitting {
		s.ambiguousTurns.add(tid)
	} else {
		s.canceledTurns.add(tid)
	}
	s.previewOpen = false
	s.mu.Unlock()

	var cbErr error
	if cb.Cancel != nil {
		cbErr = cb.Cancel(ctx)
	}
	if cbErr != nil {
		return tid, epoch, cbErr
	}
	if wasAmbiguous || submitting {
		return tid, epoch, voicecli.ErrAmbiguousFinal
	}
	return tid, epoch, nil
}

// RecoverTurn seals the failed/canceled turn ID against redelivery, invokes
// cb.Cancel (clearing any open draft or multi-utterance ambiguous-final guard),
// and rotates to a fresh turn ID, epoch, CaptionWindow, and capture Detector
// only if the session is still on the exact (turnID, epoch) captured under the
// cancellation lock. If another call already rotated the turn while cb.Cancel
// ran, RecoverTurn returns adaturn.ErrStaleEpoch without mutating state.
func (s *Session) RecoverTurn(ctx context.Context, cb voicecli.Callbacks) error {
	tid, epoch, cancelErr := s.cancelTurn(ctx, cb)
	s.mu.Lock()
	if s.turnID != tid || s.epoch != epoch {
		s.mu.Unlock()
		if cancelErr != nil {
			return fmt.Errorf("%w: %w", adaturn.ErrStaleEpoch, cancelErr)
		}
		return adaturn.ErrStaleEpoch
	}
	resetErr := s.resetTurnLocked()
	s.mu.Unlock()
	if cancelErr != nil {
		return cancelErr
	}
	return resetErr
}

// ProcessCaptureChunk feeds float32 16 kHz mono audio into the active
// ada-conversation/capture.Detector and routes preview, revoke, and final
// events strictly through cb.
func (s *Session) ProcessCaptureChunk(ctx context.Context, chunk []float32, cb voicecli.Callbacks) (committed bool, err error) {
	if ctx == nil {
		return false, fmt.Errorf("%w: nil context", voicecli.ErrInvalidTransport)
	}
	s.mu.Lock()
	turnID := s.turnID
	epoch := s.epoch
	useLegacy := s.cfg.Rollback || !s.transcriber.UsingAdaConversation()
	events, err := s.detector.ProcessChunk(chunk)
	s.mu.Unlock()
	if err != nil {
		return false, err
	}
	for _, ev := range events {
		switch ev.Kind {
		case adacap.EventPreview:
			if useLegacy || cb.Preview == nil {
				continue
			}
			tr, _, err := s.transcriber.Transcribe(ctx, ev.WAV, "", "")
			if err != nil {
				return false, err
			}
			s.mu.Lock()
			if err := ctx.Err(); err != nil {
				s.mu.Unlock()
				return false, err
			}
			if epoch != s.epoch {
				s.mu.Unlock()
				return false, adaturn.ErrStaleEpoch
			}
			dec, obsErr := s.window.Observe(adaturn.CaptionUpdate{
				Epoch:    epoch,
				Revision: ev.Revision,
				Text:     tr.Text,
				Partial:  true,
			})
			s.mu.Unlock()
			if obsErr != nil {
				return false, obsErr
			}
			if !dec.Accepted {
				continue
			}
			if err := cb.Preview(ctx, dec.Text); err != nil {
				return false, err
			}
			s.mu.Lock()
			if epoch == s.epoch && !s.canceledTurns.has(turnID) && !s.committedTurns.has(turnID) && !s.ambiguousTurns.has(turnID) {
				s.previewOpen = true
			}
			s.mu.Unlock()

		case adacap.EventRevoke:
			s.mu.Lock()
			if epoch != s.epoch {
				s.mu.Unlock()
				return false, adaturn.ErrStaleEpoch
			}
			hasPreview := s.previewOpen
			s.mu.Unlock()
			if hasPreview && cb.Cancel != nil {
				err := cb.Cancel(ctx)
				s.mu.Lock()
				if epoch == s.epoch {
					s.previewOpen = false
				}
				s.mu.Unlock()
				if err != nil {
					return false, err
				}
			}

		case adacap.EventFinal:
			if err := s.sendWAV(ctx, turnID, epoch, ev.Revision, ev.WAV, cb); err != nil {
				return false, err
			}
			committed = true
			s.mu.Lock()
			var resetErr error
			if s.turnID == turnID && s.epoch == epoch {
				resetErr = s.resetTurnLocked()
			}
			s.mu.Unlock()
			if resetErr != nil {
				return true, resetErr
			}
		}
	}
	return committed, nil
}

// StreamPCM reads 20 ms 16 kHz mono signed 16-bit little-endian PCM frames from
// in, drives ProcessCaptureChunk, recovers cleanly after turn errors, and
// writes token-scrubbed diagnostics to errOut.
func (s *Session) StreamPCM(ctx context.Context, in io.Reader, errOut io.Writer, cb voicecli.Callbacks) error {
	if ctx == nil {
		return fmt.Errorf("%w: nil context", voicecli.ErrInvalidTransport)
	}
	if errOut == nil {
		errOut = io.Discard
	}
	const (
		frameSamples = adacap.CanonicalSampleRate * adacap.FrameMS / 1000
		frameBytes   = frameSamples * 2
	)
	buf := make([]byte, frameBytes)
	f32 := make([]float32, frameSamples)

	s.mu.Lock()
	tok := s.cfg.ConversationToken
	s.mu.Unlock()

	for {
		if _, err := io.ReadFull(in, buf); err != nil {
			if errors.Is(err, io.EOF) || ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("read pcm stream: %w", err)
		}
		for i := range frameSamples {
			sample := int16(binary.LittleEndian.Uint16(buf[i*2 : i*2+2]))
			f32[i] = float32(sample) / 32768.0
		}
		if _, err := s.ProcessCaptureChunk(ctx, f32, cb); err != nil {
			fmt.Fprintf(errOut, "[ada-conversation] turn error: %s\n", scrubToken(err.Error(), tok))
			if recErr := s.RecoverTurn(ctx, cb); recErr != nil {
				fmt.Fprintf(errOut, "[ada-conversation] turn recovery error: %s\n", scrubToken(recErr.Error(), tok))
			}
		}
	}
}
