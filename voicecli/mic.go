package voicecli

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"net/http"
	"os/exec"
	"runtime"
)

func runMicLoop(
	ctx context.Context,
	hc *http.Client,
	baseURL, swarmID, token, adaKey, audioModel, inputFmt, device string,
	threshold float64,
	silenceMs, partMs int,
	out, errOut io.Writer,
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
	cmd.Stderr = errOut
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start ffmpeg (%s %s): %w", inputFmt, device, err)
	}
	defer func() { _ = cmd.Process.Kill() }()

	fmt.Fprintf(out, "[nectere-voice] Path A mic live (%s:%s, 16kHz PCM, vad=%.3f, silence=%dms, part=%dms)\n",
		inputFmt, device, threshold, silenceMs, partMs)

	const (
		sampleRate   = 16000
		frameMs      = 20
		frameSamples = sampleRate * frameMs / 1000 // 320 samples
		frameBytes   = frameSamples * 2            // 640 bytes
	)
	buf := make([]byte, frameBytes)
	var utterance bytes.Buffer
	var current Draft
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
				current = Draft{}
				previewErr = nil
				utterance.Reset()
				framesSincePart = 0
				fmt.Fprint(out, "[mic] speech detected…\n")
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
						preview <- current.SendAudio(ctx, hc, baseURL, swarmID, token, adaKey, audioModel, "part", wav, out)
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
						previewErr = current.SendAudio(ctx, hc, baseURL, swarmID, token, adaKey, audioModel, current.FinalKind(), wav, out)
					}
					if previewErr != nil {
						fmt.Fprintf(errOut, "[mic] send error: %s\n", redactSecrets(previewErr.Error(), token, adaKey))
						if current.DraftID != "" {
							_ = current.SendTextFrame(ctx, hc, baseURL, swarmID, token, adaKey, "cancel", "", out)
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
