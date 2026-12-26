package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"mime/multipart"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"time"
)

// A draft belongs to one utterance. Use only the last successful preview
// from this client, even if another client is using the same swarm.
type draft struct {
	StreamGeneration string `json:"stream_generation,omitempty"`
	DraftID          string `json:"draft_id,omitempty"`
}

func (d draft) finalKind() string {
	if d.DraftID == "" {
		return "say"
	}
	return "end"
}

type voiceResp struct {
	SwarmID    string `json:"swarm_id"`
	Applied    bool   `json:"applied"`
	Action     string `json:"action"`
	Transcript string `json:"transcript"`
	Error      string `json:"error,omitempty"`
	Frame      struct {
		draft
		Kind string `json:"kind"`
		Seq  int    `json:"seq"`
		Root string `json:"root"`
		Edit struct {
			Op   string `json:"op"`
			Task string `json:"task"`
		} `json:"edit"`
	} `json:"frame"`
	Timing struct {
		TranscribeMs  float64 `json:"transcribe_ms"`
		ParseMs       float64 `json:"parse_ms"`
		FariVerifyMs  float64 `json:"fari_verify_ms"`
		DagMutateMs   float64 `json:"dag_mutate_ms"`
		TotalServerMs float64 `json:"total_server_ms"`
	} `json:"timing"`
}

func main() {
	var (
		nectereURL      = flag.String("nectere", "http://127.0.0.1:4173", "Nectere HTTP server base URL")
		swarmID         = flag.String("swarm", "", "Target swarm ID (if empty, uses first active swarm or -seed)")
		seedDemo        = flag.Bool("seed", false, "Seed a fresh 5-node demo swarm before listening")
		token           = flag.String("token", os.Getenv("NECTERE_TOKEN"), "Optional Nectere operator Bearer token")
		adaKey          = flag.String("ada-key", os.Getenv("ADA_API_KEY"), "Ada API key (forwarded via X-Ada-Api-Key if set)")
		audioModel      = flag.String("audio-model", "groq/whisper-large-v3-turbo", "Ada audio transcription model on ada.containerlabs.io")
		device          = flag.String("device", "default", "Audio input device for ffmpeg (Pulse/ALSA/AVFoundation)")
		inputFmt        = flag.String("format", "", "Override ffmpeg input format (default: pulse/alsa on linux, avfoundation on darwin)")
		threshold       = flag.Float64("vad-rms", 0.018, "RMS energy threshold (0..1) for voice activity detection")
		silenceMs       = flag.Int("silence-ms", 260, "Trailing silence (ms) before committing <end> frame")
		partMs          = flag.Int("part-ms", 420, "Interval (ms) during speech to emit provisional <part> ghost frames (0 disables)")
		stdinMode       = flag.Bool("stdin", false, "Read spoken commands from stdin instead of microphone")
		wavFile         = flag.String("wav", "", "Send a single WAV file and exit")
		timingFile      = flag.String("timing", "", "Read one Fari 5 timing conversation as JSON lines from a file or - for stdin")
		holdIfYes       = flag.String("hold-if-yes", "", "Authorize a hold on this task only for a final yes from -timing")
		adapterMode     = flag.String("adapter", "legacy", "Voice capture/turn adapter: legacy|ada-conversation")
		adapterRollback = flag.Bool("adapter-rollback", false, "Force rollback to the legacy voice adapter")
		adapterFallback = flag.Bool("adapter-fallback", false, "Fall back to legacy /voice-audio pre-commit if local ada-conversation is unavailable")
		adaConvURL      = flag.String("ada-conv-url", os.Getenv("NECTERE_VOICE_CONVERSATION_URL"), "Checked loopback ada-conversation HTTP base URL")
		adaConvToken    = flag.String("ada-conv-token", os.Getenv("NECTERE_VOICE_CONVERSATION_TOKEN"), "Bearer token for local ada-conversation HTTP transport")
		adaConvArm      = flag.String("ada-conv-arm", "S0", "ada-conversation capture arm (S0 baseline default)")
		adaConvSpec     = flag.Bool("ada-conv-speculation", false, "Opt into speculative capture previews when using -adapter=ada-conversation")
	)
	flag.Parse()

	base := strings.TrimRight(*nectereURL, "/")
	hc := &http.Client{Timeout: 15 * time.Second}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	targetSwarm := strings.TrimSpace(*swarmID)
	adapterCfg := voiceAdapterConfig{
		Mode:              *adapterMode,
		Rollback:          *adapterRollback,
		FallbackToLegacy:  *adapterFallback,
		ConversationURL:   *adaConvURL,
		ConversationToken: *adaConvToken,
		Arm:               *adaConvArm,
		Speculation:       *adaConvSpec,
		Threshold:         *threshold,
		SilenceMs:         *silenceMs,
	}
	resolvedAdapter, err := resolveVoiceAdapterMode(adapterCfg)
	if err != nil {
		log.Fatalf("adapter config: %v", err)
	}
	if *timingFile != "" || *holdIfYes != "" {
		if *timingFile == "" || strings.TrimSpace(*holdIfYes) == "" || targetSwarm == "" || strings.TrimSpace(*token) == "" ||
			*seedDemo || *stdinMode || *wavFile != "" || resolvedAdapter != "legacy" {
			log.Fatal("timing requires -timing FILE|- -swarm ID -hold-if-yes TASK and NECTERE_TOKEN or -token, and excludes -seed, -stdin, -wav and -adapter=ada-conversation")
		}
		if err := runTimingFile(ctx, hc, base, targetSwarm, *token, *holdIfYes, *timingFile); err != nil {
			log.Fatalf("timing: %v", err)
		}
		return
	}
	if *seedDemo {
		id, err := seedDemoSwarm(ctx, hc, base, *token)
		if err != nil {
			log.Fatalf("seed demo swarm: %v", err)
		}
		targetSwarm = id
		fmt.Printf("[nectere-voice] seeded demo swarm %s — open %s/voice\n", targetSwarm, base)
	}
	if targetSwarm == "" {
		id, err := pickFirstSwarm(ctx, hc, base, *token)
		if err != nil {
			log.Fatalf("discover swarm: %v (tip: pass -seed to create a 5-node demo swarm)", err)
		}
		targetSwarm = id
	}
	fmt.Printf("[nectere-voice] target=%s swarm=%s model=%s ui=%s/voice\n", base, targetSwarm, *audioModel, base)

	if *wavFile != "" {
		raw, err := os.ReadFile(*wavFile)
		if err != nil {
			log.Fatalf("read wav: %v", err)
		}
		if resolvedAdapter == "ada-conversation" {
			tr, err := newAdaConversationClient(adapterCfg, hc)
			if err != nil {
				log.Fatalf("init ada-conversation adapter: %v", err)
			}
			if err := tr.sendWAV(ctx, new(draft), hc, base, targetSwarm, *token, *adaKey, *audioModel, "", 1, raw); err != nil {
				log.Fatalf("send wav (ada-conversation): %v", err)
			}
			return
		}
		if err := new(draft).sendAudio(ctx, hc, base, targetSwarm, *token, *adaKey, *audioModel, "say", raw); err != nil {
			log.Fatalf("send wav: %v", err)
		}
		return
	}

	if *stdinMode {
		runStdinLoop(ctx, hc, base, targetSwarm, *token, *adaKey)
		return
	}

	if resolvedAdapter == "ada-conversation" {
		if err := runAdaConversationMicLoop(ctx, hc, base, targetSwarm, *token, *adaKey, *audioModel, *inputFmt, *device, adapterCfg); err != nil {
			log.Fatalf("ada-conversation mic loop: %v", err)
		}
		return
	}

	if err := runMicLoop(ctx, hc, base, targetSwarm, *token, *adaKey, *audioModel, *inputFmt, *device, *threshold, *silenceMs, *partMs); err != nil {
		log.Fatalf("mic loop: %v", err)
	}
}

func runStdinLoop(ctx context.Context, hc *http.Client, base, swarmID, token, adaKey string) {
	fmt.Println("[nectere-voice] stdin mode — type a command (prefix 'part:' for ghost preview, 'cancel' to abort):")
	var current draft
	sc := bufio.NewScanner(os.Stdin)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		kind := current.finalKind()
		if strings.HasPrefix(line, "part:") {
			kind = "part"
			line = strings.TrimSpace(strings.TrimPrefix(line, "part:"))
		} else if line == "cancel" {
			kind = "cancel"
		}
		if err := current.sendTextFrame(ctx, hc, base, swarmID, token, adaKey, kind, line); err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
		}
	}
}

func runMicLoop(
	ctx context.Context,
	hc *http.Client,
	base, swarmID, token, adaKey, audioModel, inputFmt, device string,
	threshold float64,
	silenceMs, partMs int,
) error {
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

	// Capture 16 kHz mono signed 16-bit little-endian PCM directly to stdout.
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

	fmt.Printf("[nectere-voice] Path A mic live (%s:%s, 16kHz PCM, vad=%.3f, silence=%dms, part=%dms)\n",
		inputFmt, device, threshold, silenceMs, partMs)

	const (
		sampleRate   = 16000
		frameMs      = 20
		frameSamples = sampleRate * frameMs / 1000 // 320 samples
		frameBytes   = frameSamples * 2            // 640 bytes
	)
	buf := make([]byte, frameBytes)
	var utterance bytes.Buffer
	var current draft
	var preview chan error
	var previewErr error
	speaking := false
	silentFrames := 0
	framesSincePart := 0
	silenceLimit := max(1, silenceMs/frameMs)
	partLimit := partMs / frameMs

	for {
		if _, err := io.ReadFull(stdout, buf); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("read pcm stream: %w", err)
		}
		rms := pcm16RMS(buf)
		if rms >= threshold {
			if !speaking {
				speaking = true
				current = draft{}
				previewErr = nil
				utterance.Reset()
				framesSincePart = 0
				fmt.Print("[mic] speech detected…\n")
			}
			silentFrames = 0
			utterance.Write(buf)
			framesSincePart++
			if partLimit > 0 && framesSincePart >= partLimit && utterance.Len() >= sampleRate/2 {
				framesSincePart = 0
				// Keep recording while one preview is in flight. Coalesce
				// interim audio and wait for its identity before any successor.
				if preview != nil {
					select {
					case previewErr = <-preview:
						preview = nil
					default:
						continue
					}
				}
				if previewErr == nil {
					wav := wrapPCM16AsWAV(utterance.Bytes(), sampleRate)
					preview = make(chan error, 1)
					go func() {
						preview <- current.sendAudio(ctx, hc, base, swarmID, token, adaKey, audioModel, "part", wav)
					}()
				}
			}
		} else if speaking {
			utterance.Write(buf)
			silentFrames++
			if silentFrames >= silenceLimit {
				speaking = false
				silentFrames = 0
				framesSincePart = 0
				pcm := append([]byte(nil), utterance.Bytes()...)
				utterance.Reset()
				// Ignore sub-120ms clicks/pops.
				if len(pcm) >= sampleRate*2*120/1000 {
					wav := wrapPCM16AsWAV(pcm, sampleRate)
					if preview != nil {
						previewErr = <-preview
						preview = nil
					}
					if previewErr == nil {
						previewErr = current.sendAudio(ctx, hc, base, swarmID, token, adaKey, audioModel, current.finalKind(), wav)
					}
					if previewErr != nil {
						fmt.Fprintf(os.Stderr, "[mic] send error: %v\n", previewErr)
						if current.DraftID != "" {
							_ = current.sendTextFrame(ctx, hc, base, swarmID, token, adaKey, "cancel", "")
						}
					}
				}
			}
		}
	}
}

func pcm16RMS(pcm []byte) float64 {
	n := len(pcm) / 2
	if n == 0 {
		return 0
	}
	var sum float64
	for i := 0; i < len(pcm); i += 2 {
		s := int16(binary.LittleEndian.Uint16(pcm[i : i+2]))
		v := float64(s) / 32768.0
		sum += v * v
	}
	return math.Sqrt(sum / float64(n))
}

func wrapPCM16AsWAV(pcm []byte, sampleRate uint32) []byte {
	var b bytes.Buffer
	dataLen := uint32(len(pcm))
	b.WriteString("RIFF")
	_ = binary.Write(&b, binary.LittleEndian, uint32(36+dataLen))
	b.WriteString("WAVEfmt ")
	_ = binary.Write(&b, binary.LittleEndian, uint32(16))
	_ = binary.Write(&b, binary.LittleEndian, uint16(1))    // PCM
	_ = binary.Write(&b, binary.LittleEndian, uint16(1))    // mono
	_ = binary.Write(&b, binary.LittleEndian, sampleRate)   // 16000 Hz
	_ = binary.Write(&b, binary.LittleEndian, sampleRate*2) // byte rate
	_ = binary.Write(&b, binary.LittleEndian, uint16(2))    // block align
	_ = binary.Write(&b, binary.LittleEndian, uint16(16))   // bits per sample
	b.WriteString("data")
	_ = binary.Write(&b, binary.LittleEndian, dataLen)
	b.Write(pcm)
	return b.Bytes()
}

func (d *draft) sendAudio(ctx context.Context, hc *http.Client, base, swarmID, token, adaKey, model, kind string, wav []byte) error {
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	fw, err := mw.CreateFormFile("file", "utterance.wav")
	if err != nil {
		return err
	}
	if _, err := fw.Write(wav); err != nil {
		return err
	}
	_ = mw.WriteField("kind", kind)
	if d.DraftID != "" {
		_ = mw.WriteField("stream_generation", d.StreamGeneration)
		_ = mw.WriteField("draft_id", d.DraftID)
	}
	_ = mw.WriteField("source", "path_a_daemon")
	if model != "" {
		_ = mw.WriteField("model", model)
	}
	if err := mw.Close(); err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		fmt.Sprintf("%s/api/swarms/%s/voice-audio?use_ada_llm=1", base, swarmID), &body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	return d.send(hc, req, token, adaKey, kind)
}

func (d *draft) sendTextFrame(ctx context.Context, hc *http.Client, base, swarmID, token, adaKey, kind, transcript string) error {
	payload, _ := json.Marshal(struct {
		draft
		Kind       string `json:"kind"`
		Transcript string `json:"transcript"`
		Source     string `json:"source"`
		UseAdaLLM  bool   `json:"use_ada_llm"`
	}{*d, kind, transcript, "path_a_daemon", true})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		fmt.Sprintf("%s/api/swarms/%s/voice-frame", base, swarmID), bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	return d.send(hc, req, token, adaKey, kind)
}

func (d *draft) send(hc *http.Client, req *http.Request, token, adaKey, kind string) error {
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if adaKey != "" {
		req.Header.Set("X-Ada-Api-Key", adaKey)
	}

	t0 := time.Now()
	resp, err := hc.Do(req)
	roundTripMs := float64(time.Since(t0).Microseconds()) / 1000.0
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var vr voiceResp
	if err := json.Unmarshal(raw, &vr); err != nil {
		return fmt.Errorf("decode voice response: %w", err)
	}
	if kind == "part" && (vr.Frame.Kind != "part" || vr.Frame.StreamGeneration == "" || vr.Frame.DraftID == "") {
		return fmt.Errorf("missing preview continuation")
	}
	*d = vr.Frame.draft
	fmt.Printf("[fari <%s> #%d] %q -> op=%s task=%s applied=%v | ada=%.1fms parse=%.2fms verify=%.2fms dag=%.2fms rtt=%.1fms\n",
		vr.Frame.Kind, vr.Frame.Seq, vr.Transcript, vr.Frame.Edit.Op, vr.Frame.Edit.Task, vr.Applied,
		vr.Timing.TranscribeMs, vr.Timing.ParseMs, vr.Timing.FariVerifyMs, vr.Timing.DagMutateMs, roundTripMs)
	if vr.Error != "" {
		fmt.Printf("  note: %s\n", vr.Error)
	}
	return nil
}

func seedDemoSwarm(ctx context.Context, hc *http.Client, base, token string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/voice-demo/seed", nil)
	if err != nil {
		return "", err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := hc.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var out struct {
		Swarm struct {
			SwarmID string `json:"swarm_id"`
		} `json:"swarm"`
	}
	if err := json.Unmarshal(raw, &out); err != nil || out.Swarm.SwarmID == "" {
		return "", fmt.Errorf("unexpected seed response: %s", string(raw))
	}
	return out.Swarm.SwarmID, nil
}

func pickFirstSwarm(ctx context.Context, hc *http.Client, base, token string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/voice-demo/config", nil)
	if err != nil {
		return "", err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := hc.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var out struct {
		Swarms []struct {
			SwarmID string `json:"swarm_id"`
		} `json:"swarms"`
	}
	if err := json.Unmarshal(raw, &out); err != nil || len(out.Swarms) == 0 {
		return "", fmt.Errorf("no active swarms found")
	}
	return out.Swarms[0].SwarmID, nil
}
