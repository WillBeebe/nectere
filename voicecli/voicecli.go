// Package voicecli implements the neutral, host-owned CLI entry point for
// nectere-voice. It owns single-copy flag parsing, stdin and legacy WAV/mic
// flows, Fari 5 timing sessions, per-utterance draft continuation state, and
// authenticated HTTP submission to a Nectere server.
//
// Optional enhanced capture adapters (such as github.com/WillBeebe/ada-conversation
// in the separate nectere/voice module) are supplied explicitly via Driver and
// receive only AdapterConfig and host-created Callbacks. They never receive
// Nectere credentials, target swarm identity, raw graph executors, or internal
// Nectere types.
package voicecli

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

const (
	// AdapterModeLegacy uses the built-in Nectere HTTP /voice-audio and /voice-frame flow.
	AdapterModeLegacy = "legacy"
	// AdapterModeAdaConversation selects the optional enhanced capture driver.
	AdapterModeAdaConversation = "ada-conversation"

	// ExitOK indicates clean completion (including -help).
	ExitOK = 0
	// ExitError indicates a runtime, network, file, capture, or timing failure.
	ExitError = 1
	// ExitUsage indicates invalid flags, invalid flag combinations, or invalid adapter config.
	ExitUsage = 2
	// ExitUnavailable indicates an explicit request for an enhanced adapter when no Driver is present.
	ExitUnavailable = 3

	defaultHTTPTimeout = 15 * time.Second
)

var (
	// ErrDriverUnavailable is returned when AdapterModeAdaConversation is selected
	// explicitly without a supplied Driver.
	ErrDriverUnavailable = errors.New(`adapter "ada-conversation" is unavailable in this build (install the enhanced nectere/voice build or pass -adapter-rollback to use legacy)`)
	// ErrFallbackNotPermitted is returned when a Driver invokes FallbackWAV without
	// -adapter-fallback opt-in or after an ambiguous/possible final submission.
	ErrFallbackNotPermitted = errors.New("voicecli: legacy audio fallback is not permitted")
	// ErrAlreadyCommitted is returned when a Driver attempts a second utterance
	// action on a single-utterance (WAV) delivery sink after commit.
	ErrAlreadyCommitted = errors.New("voicecli: utterance already committed")
	// ErrAmbiguousFinal is returned when a Driver attempts preview or final after
	// a failed final submission without first calling Cancel.
	ErrAmbiguousFinal = errors.New("voicecli: prior final submission is ambiguous; cancel before continuing")
	// ErrUtteranceCanceled is returned when a Driver attempts preview, final, or
	// fallback on a single-utterance (WAV) sink after Cancel has been called.
	ErrUtteranceCanceled = errors.New("voicecli: single-utterance sink canceled")
)

// AdapterConfig carries optional enhanced voice capture driver settings.
// It intentionally excludes Nectere base URLs, Nectere operator tokens,
// target swarm IDs, Ada API keys, and Nectere HTTP clients.
type AdapterConfig struct {
	Mode              string
	Rollback          bool
	FallbackToLegacy  bool
	ConversationURL   string
	ConversationToken string
	Arm               string
	Speculation       bool
	Threshold         float64
	SilenceMs         int
	InputFormat       string
	Device            string
}

// Callbacks delivers validated capture observations from an optional Driver to
// the Nectere client without exposing Nectere credentials, target swarm
// selection, HTTP transport, or draft continuation state.
//
// All callbacks are safe for sequential or concurrent use; the host serializes
// draft continuation updates internally.
type Callbacks struct {
	// Preview sends a provisional transcript frame ("part") bound to the
	// client's latest per-utterance draft continuation.
	Preview func(ctx context.Context, transcript string) error
	// Final sends a committed transcript frame ("end" when a preview draft
	// is open, otherwise "say") and clears the open draft continuation on success.
	Final func(ctx context.Context, transcript string) error
	// Cancel cancels the currently open preview draft ("cancel") if any and clears
	// local draft continuation state (even if the cancel request fails).
	// On RunMic (multi-utterance), Cancel is a no-op returning nil when no draft
	// is open and resets any ambiguous-final guard so the next utterance proceeds.
	// On RunWAV (single-utterance), Cancel is terminal (even with no open draft or
	// if the cancel request fails): subsequent Preview, Final, and FallbackWAV
	// calls fail without issuing HTTP requests, and any prior ambiguous-final
	// guard remains latched so FallbackWAV cannot run after a possible commit.
	Cancel func(ctx context.Context) error
	// FallbackWAV performs a permitted pre-commit legacy /voice-audio upload
	// using the client's Nectere credentials, target swarm, and audio model.
	// Callers retain ownership of wav; the client does not retain the slice
	// after returning. Returns ErrFallbackNotPermitted unless -adapter-fallback
	// was explicitly enabled and no final submission is ambiguous.
	FallbackWAV func(ctx context.Context, wav []byte) error
}

// Driver implements the optional enhanced voice capture and transcription
// adapter. Drivers receive only AdapterConfig and host-owned Callbacks.
type Driver interface {
	// Validate checks adapter-specific configuration (such as capture arm and
	// speculation opt-in) before -seed, network I/O, or capture.
	Validate(cfg AdapterConfig) error
	// RunWAV processes a single read-only WAV payload and delivers observations via cb.
	RunWAV(ctx context.Context, cfg AdapterConfig, wav []byte, cb Callbacks) error
	// RunMic runs continuous microphone capture and delivers observations via cb,
	// writing redacted diagnostic notices to errOut.
	RunMic(ctx context.Context, cfg AdapterConfig, errOut io.Writer, cb Callbacks) error
}

// ResolveAdapterMode resolves the requested adapter mode without executing
// network I/O or capture. Rollback always selects AdapterModeLegacy and
// ignores driver presence and adapter-specific fields. Empty mode defaults to
// AdapterModeLegacy even when ConversationURL is populated.
func ResolveAdapterMode(cfg AdapterConfig, optionalDriver Driver) (string, error) {
	if cfg.Rollback {
		return AdapterModeLegacy, nil
	}
	mode := strings.ToLower(strings.TrimSpace(cfg.Mode))
	if mode == "" || mode == AdapterModeLegacy {
		return AdapterModeLegacy, nil
	}
	if mode != AdapterModeAdaConversation {
		return "", fmt.Errorf("unsupported -adapter %q (want legacy or ada-conversation)", cfg.Mode)
	}
	if optionalDriver == nil {
		return "", ErrDriverUnavailable
	}
	if err := optionalDriver.Validate(cfg); err != nil {
		return "", err
	}
	return AdapterModeAdaConversation, nil
}

// Run executes the nectere-voice CLI using a fresh per-call flag.FlagSet and
// returns a classified exit status (ExitOK, ExitError, ExitUsage, ExitUnavailable).
//
// The caller retains ownership of in, out, and errOut. Run never closes out or
// errOut, and never closes in on normal return. When -timing - is active and
// ctx is canceled while scanning, Run closes in if it implements io.Closer so
// blocking reads unblock promptly.
func Run(ctx context.Context, args []string, in io.Reader, out, errOut io.Writer, optionalDriver Driver) int {
	if ctx == nil {
		ctx = context.Background()
	}
	if in == nil {
		in = strings.NewReader("")
	}
	if out == nil {
		out = io.Discard
	}
	if errOut == nil {
		errOut = io.Discard
	}

	var flagBuf bytes.Buffer
	fs := flag.NewFlagSet("nectere-voice", flag.ContinueOnError)
	fs.SetOutput(&flagBuf)
	var (
		nectereURL      = fs.String("nectere", "http://127.0.0.1:4173", "Nectere HTTP server base URL")
		swarmID         = fs.String("swarm", "", "Target swarm ID (if empty, uses first active swarm or -seed)")
		seedDemo        = fs.Bool("seed", false, "Seed a fresh 5-node demo swarm before listening")
		token           = fs.String("token", "", "Optional Nectere operator Bearer token (default: $NECTERE_TOKEN)")
		adaKey          = fs.String("ada-key", "", "Ada API key, forwarded via X-Ada-Api-Key if set (default: $ADA_API_KEY)")
		audioModel      = fs.String("audio-model", "groq/whisper-large-v3-turbo", "Ada audio transcription model on ada.containerlabs.io")
		device          = fs.String("device", "default", "Audio input device for ffmpeg (Pulse/ALSA/AVFoundation)")
		inputFmt        = fs.String("format", "", "Override ffmpeg input format (default: pulse/alsa on linux, avfoundation on darwin)")
		threshold       = fs.Float64("vad-rms", 0.018, "RMS energy threshold (0..1) for voice activity detection")
		silenceMs       = fs.Int("silence-ms", 260, "Trailing silence (ms) before committing <end> frame")
		partMs          = fs.Int("part-ms", 420, "Interval (ms) during speech to emit provisional <part> ghost frames (0 disables)")
		stdinMode       = fs.Bool("stdin", false, "Read spoken commands from stdin instead of microphone")
		wavFile         = fs.String("wav", "", "Send a single WAV file and exit")
		timingFile      = fs.String("timing", "", "Read one Fari 5 timing conversation as JSON lines from a file or - for stdin")
		holdIfYes       = fs.String("hold-if-yes", "", "Authorize a hold on this task only for a final yes from -timing")
		adapterMode     = fs.String("adapter", AdapterModeLegacy, "Voice capture/turn adapter: legacy|ada-conversation")
		adapterRollback = fs.Bool("adapter-rollback", false, "Force rollback to the legacy voice adapter")
		adapterFallback = fs.Bool("adapter-fallback", false, "Fall back to legacy /voice-audio pre-commit if local ada-conversation is unavailable")
		adaConvURL      = fs.String("ada-conv-url", "", "Checked loopback ada-conversation HTTP base URL (default: $NECTERE_VOICE_CONVERSATION_URL)")
		adaConvToken    = fs.String("ada-conv-token", "", "Bearer token for local ada-conversation HTTP transport (default: $NECTERE_VOICE_CONVERSATION_TOKEN)")
		adaConvArm      = fs.String("ada-conv-arm", "S0", "ada-conversation capture arm (S0 baseline default)")
		adaConvSpec     = fs.Bool("ada-conv-speculation", false, "Opt into speculative capture previews when using -adapter=ada-conversation")
	)
	if err := fs.Parse(args); err != nil {
		redacted := redactSecrets(
			flagBuf.String(),
			*token, *adaKey, *adaConvToken,
			os.Getenv("NECTERE_TOKEN"), os.Getenv("ADA_API_KEY"), os.Getenv("NECTERE_VOICE_CONVERSATION_TOKEN"),
		)
		_, _ = io.WriteString(errOut, redacted)
		if errors.Is(err, flag.ErrHelp) {
			return ExitOK
		}
		return ExitUsage
	}

	setFlags := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		setFlags[f.Name] = true
	})
	if !setFlags["token"] {
		*token = os.Getenv("NECTERE_TOKEN")
	}
	if !setFlags["ada-key"] {
		*adaKey = os.Getenv("ADA_API_KEY")
	}
	if !setFlags["ada-conv-url"] {
		*adaConvURL = os.Getenv("NECTERE_VOICE_CONVERSATION_URL")
	}
	if !setFlags["ada-conv-token"] {
		*adaConvToken = os.Getenv("NECTERE_VOICE_CONVERSATION_TOKEN")
	}

	fail := func(code int, prefix string, err error) int {
		msg := redactSecrets(err.Error(), *token, *adaKey, *adaConvToken)
		if prefix != "" {
			fmt.Fprintf(errOut, "nectere-voice: %s: %s\n", prefix, msg)
		} else {
			fmt.Fprintf(errOut, "nectere-voice: %s\n", msg)
		}
		return code
	}

	base := strings.TrimRight(*nectereURL, "/")
	targetSwarm := strings.TrimSpace(*swarmID)
	adapterCfg := AdapterConfig{
		Mode:              *adapterMode,
		Rollback:          *adapterRollback,
		FallbackToLegacy:  *adapterFallback,
		ConversationURL:   *adaConvURL,
		ConversationToken: *adaConvToken,
		Arm:               *adaConvArm,
		Speculation:       *adaConvSpec,
		Threshold:         *threshold,
		SilenceMs:         *silenceMs,
		InputFormat:       *inputFmt,
		Device:            *device,
	}

	resolvedAdapter, err := ResolveAdapterMode(adapterCfg, optionalDriver)
	if err != nil {
		if errors.Is(err, ErrDriverUnavailable) {
			return fail(ExitUnavailable, "", ErrDriverUnavailable)
		}
		return fail(ExitUsage, "adapter config", err)
	}

	hc := newHTTPClient(nil)

	if *timingFile != "" || *holdIfYes != "" {
		if *timingFile == "" || strings.TrimSpace(*holdIfYes) == "" || targetSwarm == "" || strings.TrimSpace(*token) == "" ||
			*seedDemo || *stdinMode || *wavFile != "" || resolvedAdapter != AdapterModeLegacy {
			fmt.Fprintln(errOut, "nectere-voice: timing requires -timing FILE|- -swarm ID -hold-if-yes TASK and NECTERE_TOKEN or -token, and excludes -seed, -stdin, -wav and -adapter=ada-conversation")
			return ExitUsage
		}
		if err := RunTimingFile(ctx, hc, base, targetSwarm, *token, *holdIfYes, *timingFile, in, out); err != nil {
			return fail(ExitError, "timing", err)
		}
		return ExitOK
	}

	if *seedDemo {
		id, err := seedDemoSwarm(ctx, hc, base, *token)
		if err != nil {
			return fail(ExitError, "seed demo swarm", err)
		}
		targetSwarm = id
		fmt.Fprintf(out, "[nectere-voice] seeded demo swarm %s — open %s/voice\n", targetSwarm, base)
	}
	if targetSwarm == "" {
		id, err := pickFirstSwarm(ctx, hc, base, *token)
		if err != nil {
			return fail(ExitError, "discover swarm", fmt.Errorf("%w (tip: pass -seed to create a 5-node demo swarm)", err))
		}
		targetSwarm = id
	}
	fmt.Fprintf(out, "[nectere-voice] target=%s swarm=%s model=%s ui=%s/voice\n", base, targetSwarm, *audioModel, base)

	if *wavFile != "" {
		raw, err := os.ReadFile(*wavFile)
		if err != nil {
			return fail(ExitError, "read wav", err)
		}
		if resolvedAdapter == AdapterModeAdaConversation {
			sink := newDeliverySink(hc, base, targetSwarm, *token, *adaKey, *audioModel, out, adapterCfg.FallbackToLegacy, true)
			if err := optionalDriver.RunWAV(ctx, adapterCfg, raw, sink.callbacks()); err != nil {
				return fail(ExitError, "send wav (ada-conversation)", err)
			}
			return ExitOK
		}
		if err := new(Draft).SendAudio(ctx, hc, base, targetSwarm, *token, *adaKey, *audioModel, "say", raw, out); err != nil {
			return fail(ExitError, "send wav", err)
		}
		return ExitOK
	}

	if *stdinMode {
		RunStdin(ctx, hc, base, targetSwarm, *token, *adaKey, in, out, errOut)
		return ExitOK
	}

	if resolvedAdapter == AdapterModeAdaConversation {
		sink := newDeliverySink(hc, base, targetSwarm, *token, *adaKey, *audioModel, out, adapterCfg.FallbackToLegacy, false)
		if err := optionalDriver.RunMic(ctx, adapterCfg, errOut, sink.callbacks()); err != nil {
			return fail(ExitError, "ada-conversation mic loop", err)
		}
		return ExitOK
	}

	if err := runMicLoop(ctx, hc, base, targetSwarm, *token, *adaKey, *audioModel, *inputFmt, *device, *threshold, *silenceMs, *partMs, out, errOut); err != nil {
		return fail(ExitError, "mic loop", err)
	}
	return ExitOK
}

func newHTTPClient(base *http.Client) *http.Client {
	var client http.Client
	if base != nil {
		client = *base
	} else {
		client.Timeout = defaultHTTPTimeout
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &client
}

func redactSecrets(msg string, secrets ...string) string {
	for _, s := range secrets {
		if s == "" {
			continue
		}
		msg = strings.ReplaceAll(msg, s, "[REDACTED]")
	}
	return msg
}
