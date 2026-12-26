package main

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"

	adacap "github.com/WillBeebe/ada-conversation/capture"
	adaturn "github.com/WillBeebe/ada-conversation/turn"
	"github.com/WillBeebe/nectere/v2/internal/voicegraph"
)

type voiceAdapterConfig struct {
	Mode              string
	Rollback          bool
	FallbackToLegacy  bool
	ConversationURL   string
	ConversationToken string
	ConversationEng   *adaturn.Engine
	Arm               string
	Speculation       bool
	Threshold         float64
	SilenceMs         int
}

func resolveVoiceAdapterMode(cfg voiceAdapterConfig) (string, error) {
	if cfg.Rollback {
		return voicegraph.AdapterModeLegacy, nil
	}
	mode := strings.ToLower(strings.TrimSpace(cfg.Mode))
	if mode == "" || mode == voicegraph.AdapterModeLegacy {
		return voicegraph.AdapterModeLegacy, nil
	}
	if mode != voicegraph.AdapterModeAdaConversation {
		return "", fmt.Errorf("unsupported -adapter %q (want legacy or ada-conversation)", cfg.Mode)
	}
	arm := adacap.Arm(strings.TrimSpace(cfg.Arm))
	if arm == "" {
		arm = adacap.ArmS0
	}
	if !adacap.ValidArm(arm) {
		return "", fmt.Errorf("invalid -ada-conv-arm %q", cfg.Arm)
	}
	if arm != adacap.ArmS0 && !cfg.Speculation {
		return "", fmt.Errorf("non-S0 arm %q requires -ada-conv-speculation=true", arm)
	}
	return voicegraph.AdapterModeAdaConversation, nil
}

// adaConversationClient connects nectere-voice audio capture and local
// ada-conversation transcription to Nectere's authenticated /voice-frame and
// /voice-audio endpoints while keeping swarm selection, continuation binding,
// parsing, and command authority strictly in Nectere.
type adaConversationClient struct {
	mu             sync.Mutex
	cfg            voiceAdapterConfig
	ada            *voicegraph.AdaClient
	detector       *adacap.Detector
	sessionID      string
	turnID         string
	epoch          uint64
	window         *adaturn.CaptionWindow
	committedTurns map[string]struct{}
	canceledTurns  map[string]struct{}
}

func newAdaConversationClient(cfg voiceAdapterConfig, hc *http.Client) (*adaConversationClient, error) {
	mode, err := resolveVoiceAdapterMode(cfg)
	if err != nil {
		return nil, err
	}
	if mode == voicegraph.AdapterModeAdaConversation && cfg.ConversationEng == nil {
		if _, err := voicegraph.ValidateConversationBaseURL(cfg.ConversationURL); err != nil {
			return nil, err
		}
		if strings.TrimSpace(cfg.ConversationToken) == "" {
			return nil, fmt.Errorf("%w: -ada-conv-token required for loopback HTTP transport", voicegraph.ErrInvalidConversationTransport)
		}
	}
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
	det, err := adacap.NewDetector(adacap.Config{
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
	if err != nil {
		return nil, err
	}
	sid := adaturn.NewUUID()
	tid := adaturn.NewUUID()
	win, err := adaturn.NewCaptionWindow(sid, tid, 1)
	if err != nil {
		return nil, err
	}
	ada := voicegraph.NewAdaClient(voicegraph.AdaConfig{
		AdapterMode:        mode,
		ConversationURL:    cfg.ConversationURL,
		ConversationToken:  cfg.ConversationToken,
		ConversationEngine: cfg.ConversationEng,
		HTTPClient:         hc,
	})
	return &adaConversationClient{
		cfg:            cfg,
		ada:            ada,
		detector:       det,
		sessionID:      sid,
		turnID:         tid,
		epoch:          1,
		window:         win,
		committedTurns: make(map[string]struct{}),
		canceledTurns:  make(map[string]struct{}),
	}, nil
}

func (c *adaConversationClient) rollbackToLegacy() {
	c.mu.Lock()
	c.cfg.Rollback = true
	c.ada.UseLegacyAdapter()
	c.mu.Unlock()
}

func (c *adaConversationClient) usingLegacy() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cfg.Rollback || !c.ada.UsingAdaConversation()
}

func (c *adaConversationClient) resetTurnLocked() error {
	arm := adacap.Arm(strings.TrimSpace(c.cfg.Arm))
	if arm == "" {
		arm = adacap.ArmS0
	}
	thresh := float32(c.cfg.Threshold)
	if thresh <= 0 {
		thresh = adacap.DefaultVoiceThreshold
	}
	gateMS := c.cfg.SilenceMs
	if gateMS <= 0 {
		gateMS = adacap.EndpointGateMS
	}
	det, err := adacap.NewDetector(adacap.Config{
		SampleRate:        adacap.CanonicalSampleRate,
		Arm:               arm,
		Mode:              adacap.CaptureModeWorklet,
		Enabled:           c.cfg.Speculation,
		Consented:         c.cfg.Speculation,
		SourceMic:         true,
		PrivateRoute:      true,
		BackendCompatible: true,
		VoiceThreshold:    thresh,
		EndpointGateMS:    gateMS,
	})
	if err != nil {
		return err
	}
	nextEpoch := c.epoch + 1
	nextTurnID := adaturn.NewUUID()
	if err := c.window.Reset(nextEpoch, nextTurnID); err != nil {
		return err
	}
	c.detector = det
	c.epoch = nextEpoch
	c.turnID = nextTurnID
	return nil
}

func (c *adaConversationClient) sendWAV(
	ctx context.Context,
	d *draft,
	hc *http.Client,
	base, swarmID, token, adaKey, audioModel, turnID string,
	revision int,
	wav []byte,
) error {
	c.mu.Lock()
	if strings.TrimSpace(turnID) == "" {
		turnID = c.turnID
	}
	if _, done := c.committedTurns[turnID]; done {
		c.mu.Unlock()
		return voicegraph.ErrDuplicateTurnEffect
	}
	if _, canceled := c.canceledTurns[turnID]; canceled {
		c.mu.Unlock()
		return adaturn.ErrTurnStopped
	}
	useLegacy := c.cfg.Rollback || !c.ada.UsingAdaConversation()
	fallbackOK := c.cfg.FallbackToLegacy
	epoch := c.epoch
	c.mu.Unlock()

	if useLegacy {
		if err := d.sendAudio(ctx, hc, base, swarmID, token, adaKey, audioModel, d.finalKind(), wav); err != nil {
			return err
		}
		c.mu.Lock()
		c.committedTurns[turnID] = struct{}{}
		c.mu.Unlock()
		return nil
	}

	tr, err := c.ada.TranscribeAudio(ctx, wav, "utterance.wav", "", "")
	if err != nil {
		// Pre-commit fallback to legacy /voice-audio is allowed ONLY on local
		// availability failures when explicitly enabled, never on 401/403 auth errors.
		if fallbackOK && !errors.Is(err, voicegraph.ErrUnauthorizedTurn) && !errors.Is(err, voicegraph.ErrInvalidConversationTransport) && ctx.Err() == nil {
			if fbErr := d.sendAudio(ctx, hc, base, swarmID, token, adaKey, audioModel, d.finalKind(), wav); fbErr != nil {
				return fbErr
			}
			c.mu.Lock()
			c.committedTurns[turnID] = struct{}{}
			c.mu.Unlock()
			return nil
		}
		return err
	}

	c.mu.Lock()
	if _, done := c.committedTurns[turnID]; done {
		c.mu.Unlock()
		return voicegraph.ErrDuplicateTurnEffect
	}
	if _, canceled := c.canceledTurns[turnID]; canceled {
		c.mu.Unlock()
		return adaturn.ErrTurnStopped
	}
	dec, obsErr := c.window.Observe(adaturn.CaptionUpdate{
		Epoch:    epoch,
		Revision: revision,
		Text:     tr.Text,
		Partial:  false,
	})
	if obsErr != nil {
		c.mu.Unlock()
		return obsErr
	}
	if !dec.CommittedFinal {
		c.mu.Unlock()
		return voicegraph.ErrNonFinalConversationEvent
	}
	c.mu.Unlock()

	if err := d.sendTextFrame(ctx, hc, base, swarmID, token, adaKey, d.finalKind(), dec.Text); err != nil {
		return err
	}
	c.mu.Lock()
	c.committedTurns[turnID] = struct{}{}
	c.mu.Unlock()
	return nil
}

func (c *adaConversationClient) cancelTurn(ctx context.Context, d *draft, hc *http.Client, base, swarmID, token, adaKey string) error {
	c.mu.Lock()
	c.window.Cancel()
	c.canceledTurns[c.turnID] = struct{}{}
	c.mu.Unlock()

	if d != nil && d.DraftID != "" {
		err := d.sendTextFrame(ctx, hc, base, swarmID, token, adaKey, "cancel", "")
		if err != nil {
			*d = draft{}
		}
		return err
	}
	return nil
}

// recoverTurn seals the failed/canceled turn ID against redelivery, clears any
// open draft continuation (even if cancel POST fails), and rotates to a fresh
// turn ID, epoch, CaptionWindow, and capture Detector so future utterances proceed.
func (c *adaConversationClient) recoverTurn(ctx context.Context, d *draft, hc *http.Client, base, swarmID, token, adaKey string) error {
	cancelErr := c.cancelTurn(ctx, d, hc, base, swarmID, token, adaKey)
	if d != nil {
		*d = draft{}
	}
	c.mu.Lock()
	resetErr := c.resetTurnLocked()
	c.mu.Unlock()
	if cancelErr != nil {
		return cancelErr
	}
	return resetErr
}

func (c *adaConversationClient) processCaptureChunk(
	ctx context.Context,
	d *draft,
	hc *http.Client,
	base, swarmID, token, adaKey, audioModel string,
	chunk []float32,
) (committed bool, err error) {
	c.mu.Lock()
	det := c.detector
	turnID := c.turnID
	epoch := c.epoch
	c.mu.Unlock()

	events, err := det.ProcessChunk(chunk)
	if err != nil {
		return false, err
	}
	for _, ev := range events {
		switch ev.Kind {
		case adacap.EventPreview:
			tr, err := c.ada.TranscribeAudio(ctx, ev.WAV, "preview.wav", "", "")
			if err != nil {
				return false, err
			}
			c.mu.Lock()
			dec, obsErr := c.window.Observe(adaturn.CaptionUpdate{
				Epoch:    epoch,
				Revision: ev.Revision,
				Text:     tr.Text,
				Partial:  true,
			})
			c.mu.Unlock()
			if obsErr != nil {
				return false, obsErr
			}
			if !dec.Accepted {
				continue
			}
			if err := d.sendTextFrame(ctx, hc, base, swarmID, token, adaKey, "part", dec.Text); err != nil {
				return false, err
			}
		case adacap.EventRevoke:
			if d.DraftID != "" {
				if err := d.sendTextFrame(ctx, hc, base, swarmID, token, adaKey, "cancel", ""); err != nil {
					return false, err
				}
			}
		case adacap.EventFinal:
			if err := c.sendWAV(ctx, d, hc, base, swarmID, token, adaKey, audioModel, turnID, ev.Revision, ev.WAV); err != nil {
				return false, err
			}
			committed = true
			c.mu.Lock()
			_ = c.resetTurnLocked()
			c.mu.Unlock()
		}
	}
	return committed, nil
}

func runAdaConversationMicLoop(
	ctx context.Context,
	hc *http.Client,
	base, swarmID, token, adaKey, audioModel, inputFmt, device string,
	cfg voiceAdapterConfig,
) error {
	tr, err := newAdaConversationClient(cfg, hc)
	if err != nil {
		return err
	}
	ffmpegPath, err := exec.LookPath("ffmpeg")
	if err != nil {
		return fmt.Errorf("ffmpeg not found in PATH (install ffmpeg or use -stdin / -wav): %w", err)
	}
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
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start ffmpeg (%s %s): %w", inputFmt, device, err)
	}
	defer func() { _ = cmd.Process.Kill() }()

	return streamAdaConversationPCM(ctx, stdout, tr, hc, base, swarmID, token, adaKey, audioModel)
}

func streamAdaConversationPCM(
	ctx context.Context,
	in io.Reader,
	tr *adaConversationClient,
	hc *http.Client,
	base, swarmID, token, adaKey, audioModel string,
) error {
	const (
		frameSamples = adacap.CanonicalSampleRate * adacap.FrameMS / 1000
		frameBytes   = frameSamples * 2
	)
	buf := make([]byte, frameBytes)
	f32 := make([]float32, frameSamples)
	var current draft

	for {
		if _, err := io.ReadFull(in, buf); err != nil {
			if errors.Is(err, io.EOF) || ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("read pcm stream: %w", err)
		}
		for i := range frameSamples {
			s := int16(binary.LittleEndian.Uint16(buf[i*2 : i*2+2]))
			f32[i] = float32(s) / 32768.0
		}
		if _, err := tr.processCaptureChunk(ctx, &current, hc, base, swarmID, token, adaKey, audioModel, f32); err != nil {
			fmt.Fprintf(os.Stderr, "[ada-conversation] turn error: %v\n", err)
			if recErr := tr.recoverTurn(ctx, &current, hc, base, swarmID, token, adaKey); recErr != nil {
				fmt.Fprintf(os.Stderr, "[ada-conversation] turn recovery error: %v\n", recErr)
			}
		}
	}
}
