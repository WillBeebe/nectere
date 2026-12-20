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

type voiceResp struct {
	SwarmID    string `json:"swarm_id"`
	Applied    bool   `json:"applied"`
	Action     string `json:"action"`
	Transcript string `json:"transcript"`
	Error      string `json:"error,omitempty"`
	Frame      struct {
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
		nectereURL  = flag.String("nectere", "http://127.0.0.1:4173", "Nectere HTTP server base URL")
		swarmID     = flag.String("swarm", "", "Target swarm ID (if empty, uses first active swarm or -seed)")
		seedDemo    = flag.Bool("seed", false, "Seed a fresh 5-node demo swarm before listening")
		token       = flag.String("token", os.Getenv("NECTERE_TOKEN"), "Optional Nectere operator Bearer token")
		adaKey      = flag.String("ada-key", os.Getenv("ADA_API_KEY"), "Ada API key (forwarded via X-Ada-Api-Key if set)")
		audioModel  = flag.String("audio-model", "groq/whisper-large-v3-turbo", "Ada audio transcription model on ada.containerlabs.io")
		device      = flag.String("device", "default", "Audio input device for ffmpeg (Pulse/ALSA/AVFoundation)")
		inputFmt    = flag.String("format", "", "Override ffmpeg input format (default: pulse/alsa on linux, avfoundation on darwin)")
		threshold   = flag.Float64("vad-rms", 0.018, "RMS energy threshold (0..1) for voice activity detection")
		silenceMs   = flag.Int("silence-ms", 260, "Trailing silence (ms) before committing <end> frame")
		partMs      = flag.Int("part-ms", 420, "Interval (ms) during speech to emit provisional <part> ghost frames (0 disables)")
		stdinMode   = flag.Bool("stdin", false, "Read spoken commands from stdin instead of microphone")
		wavFile     = flag.String("wav", "", "Send a single WAV file and exit")
	)
	flag.Parse()

	base := strings.TrimRight(*nectereURL, "/")
	hc := &http.Client{Timeout: 15 * time.Second}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	targetSwarm := strings.TrimSpace(*swarmID)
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
		if err := sendAudio(ctx, hc, base, targetSwarm, *token, *adaKey, *audioModel, "end", raw); err != nil {
			log.Fatalf("send wav: %v", err)
		}
		return
	}

	if *stdinMode {
		runStdinLoop(ctx, hc, base, targetSwarm, *token, *adaKey)
		return
	}

	if err := runMicLoop(ctx, hc, base, targetSwarm, *token, *adaKey, *audioModel, *inputFmt, *device, *threshold, *silenceMs, *partMs); err != nil {
		log.Fatalf("mic loop: %v", err)
	}
}

func runStdinLoop(ctx context.Context, hc *http.Client, base, swarmID, token, adaKey string) {
	fmt.Println("[nectere-voice] stdin mode — type a command (prefix 'part:' for ghost preview, 'cancel' to abort):")
	sc := bufio.NewScanner(os.Stdin)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		kind := "end"
		if strings.HasPrefix(line, "part:") {
			kind = "part"
			line = strings.TrimSpace(strings.TrimPrefix(line, "part:"))
		} else if line == "cancel" {
			kind = "cancel"
		}
		if err := sendTextFrame(ctx, hc, base, swarmID, token, adaKey, kind, line); err != nil {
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
				utterance.Reset()
				framesSincePart = 0
				fmt.Print("[mic] speech detected…\n")
			}
			silentFrames = 0
			utterance.Write(buf)
			framesSincePart++
			if partLimit > 0 && framesSincePart >= partLimit && utterance.Len() >= sampleRate/2 {
				framesSincePart = 0
				wav := wrapPCM16AsWAV(utterance.Bytes(), sampleRate)
				go func(data []byte) {
					_ = sendAudio(ctx, hc, base, swarmID, token, adaKey, audioModel, "part", data)
				}(wav)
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
					if err := sendAudio(ctx, hc, base, swarmID, token, adaKey, audioModel, "end", wav); err != nil {
						fmt.Fprintf(os.Stderr, "[mic] send error: %v\n", err)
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
	_ = binary.Write(&b, binary.LittleEndian, uint16(1))            // PCM
	_ = binary.Write(&b, binary.LittleEndian, uint16(1))            // mono
	_ = binary.Write(&b, binary.LittleEndian, sampleRate)           // 16000 Hz
	_ = binary.Write(&b, binary.LittleEndian, sampleRate*2)         // byte rate
	_ = binary.Write(&b, binary.LittleEndian, uint16(2))            // block align
	_ = binary.Write(&b, binary.LittleEndian, uint16(16))           // bits per sample
	b.WriteString("data")
	_ = binary.Write(&b, binary.LittleEndian, dataLen)
	b.Write(pcm)
	return b.Bytes()
}

func sendAudio(ctx context.Context, hc *http.Client, base, swarmID, token, adaKey, model, kind string, wav []byte) error {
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
	printVoiceResp(raw, roundTripMs)
	return nil
}

func sendTextFrame(ctx context.Context, hc *http.Client, base, swarmID, token, adaKey, kind, transcript string) error {
	payload, _ := json.Marshal(map[string]any{
		"kind":        kind,
		"transcript":  transcript,
		"source":      "path_a_daemon",
		"use_ada_llm": true,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		fmt.Sprintf("%s/api/swarms/%s/voice-frame", base, swarmID), bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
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
	printVoiceResp(raw, roundTripMs)
	return nil
}

func printVoiceResp(raw []byte, roundTripMs float64) {
	var vr voiceResp
	if err := json.Unmarshal(raw, &vr); err != nil {
		fmt.Printf("[fari] raw=%s\n", string(raw))
		return
	}
	fmt.Printf("[fari <%s> #%d] %q -> op=%s task=%s applied=%v | ada=%.1fms parse=%.2fms verify=%.2fms dag=%.2fms rtt=%.1fms\n",
		vr.Frame.Kind, vr.Frame.Seq, vr.Transcript, vr.Frame.Edit.Op, vr.Frame.Edit.Task, vr.Applied,
		vr.Timing.TranscribeMs, vr.Timing.ParseMs, vr.Timing.FariVerifyMs, vr.Timing.DagMutateMs, roundTripMs)
	if vr.Error != "" {
		fmt.Printf("  note: %s\n", vr.Error)
	}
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
