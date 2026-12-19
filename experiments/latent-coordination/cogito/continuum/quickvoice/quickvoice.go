// Package quickvoice produces short local mono WAV replies without using a
// sound device. A single bounded eSpeak process serves all three speakers.
// On macOS the installed system voices provide an independent fallback.
package quickvoice

import (
	"context"
	_ "embed"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

//go:embed worker.py
var worker string

const (
	maxPCM = 24000 * 2 * 40
	say    = "/usr/bin/say"
)

var voices = map[string]string{"atlas": "Daniel", "lumen": "Samantha", "nova": "Karen"}
var unavailable = errors.New("local quick voice unavailable")
var gate = make(chan struct{}, 1)
var resident struct {
	cmd    *exec.Cmd
	input  *json.Encoder
	output io.Reader
	retry  time.Time
}

func installed(path string) bool {
	if !filepath.IsAbs(path) {
		return false
	}
	fi, err := os.Stat(path)
	return err == nil && fi.Mode().IsRegular() && fi.Mode()&0111 != 0
}

// Available checks for configured binaries. Speak verifies actual audio.
func Available() bool {
	return installed(os.Getenv("VOICE_PYTHON")) || (runtime.GOOS == "darwin" && installed(say))
}

func clean(text string) string {
	if !utf8.ValidString(text) || len(text) > 1200 || utf8.RuneCountInString(text) > 300 {
		return ""
	}
	// Strip command delimiters before handing any text to a speech engine.
	text = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || strings.ContainsRune("[]<>", r) {
			return ' '
		}
		return r
	}, text)
	return strings.Join(strings.Fields(text), " ")
}

// Warm primes the optional resident worker before the first live reply.
// Only this startup call gets a longer deadline on a loaded machine.
func Warm(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	select {
	case gate <- struct{}{}:
		defer func() { <-gate }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if resident.cmd == nil && !start() {
		return unavailable
	}
	if synthesize(ctx, "Ready.", "atlas") == nil {
		shutdown()
		return unavailable
	}
	return nil
}

// Speak accepts up to 300 Unicode characters. It returns a mono PCM16 WAV
// at 24 kHz (resident adapter) or 22.05 kHz (system fallback).
func Speak(ctx context.Context, text, mind string) ([]byte, error) {
	voice, ok := voices[mind]
	text = clean(text)
	if !ok || text == "" {
		return nil, errors.New("invalid voice or reply")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	select {
	case gate <- struct{}{}:
		defer func() { <-gate }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if time.Now().After(resident.retry) && (resident.cmd != nil || start()) {
		if wav := synthesize(ctx, text, mind); wav != nil {
			return wav, nil
		}
		shutdown()
		if ctx.Err() == nil {
			resident.retry = time.Now().Add(time.Minute)
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if runtime.GOOS == "darwin" && installed(say) {
		return systemVoice(ctx, text, voice)
	}
	return nil, unavailable
}

func start() bool {
	python := os.Getenv("VOICE_PYTHON")
	if !installed(python) {
		return false
	}
	// Use the streaming recognizer's adapter for a relocated, trimpath build.
	var source string
	if path := os.Getenv("COGITO_LIVE_SPEECH"); path != "" {
		if !filepath.IsAbs(path) || filepath.Base(path) != "speech.py" {
			return false
		}
		source = filepath.Dir(path)
	} else {
		_, file, _, ok := runtime.Caller(0)
		if !ok || !filepath.IsAbs(file) {
			return false
		}
		source = filepath.Join(filepath.Dir(file), "..", "..", "live")
	}
	cmd := exec.Command(python, "-IBu", "-c", worker, source)
	in, err := cmd.StdinPipe()
	if err != nil {
		return false
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		in.Close()
		return false
	}
	if cmd.Start() != nil {
		resident.retry = time.Now().Add(time.Minute)
		return false
	}
	resident.cmd, resident.input, resident.output = cmd, json.NewEncoder(in), out
	return true
}
func shutdown() {
	if cmd := resident.cmd; cmd != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		resident.cmd, resident.input, resident.output = nil, nil, nil
	}
}

// Close releases the optional child process. A subsequent call starts fresh.
func Close() {
	gate <- struct{}{}
	defer func() { <-gate }()
	shutdown()
	resident.retry = time.Time{}
}

func synthesize(ctx context.Context, text, mind string) []byte {
	proc := resident.cmd.Process
	stop := context.AfterFunc(ctx, func() { _ = proc.Kill() })
	defer stop()
	if err := resident.input.Encode([2]string{mind, text}); err != nil {
		return nil
	}
	var n uint32
	if err := binary.Read(resident.output, binary.LittleEndian, &n); err != nil || n == 0 || n > maxPCM || n%2 != 0 {
		return nil
	}
	pcm := make([]byte, n)
	if _, err := io.ReadFull(resident.output, pcm); err != nil || ctx.Err() != nil {
		return nil
	}
	return wav(pcm, 24000)
}

func systemVoice(ctx context.Context, text, voice string) ([]byte, error) {
	dir, err := os.MkdirTemp("", "quickvoice-*")
	if err != nil {
		return nil, unavailable
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "reply.wav")
	// No user text in command arguments or error messages. The private
	// directory also protects the file if say replaces it.
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return nil, unavailable
	}
	f.Close()
	cmd := exec.CommandContext(ctx, say, "-v", voice, "-r", "208", "-o", path, "--file-format=WAVE", "--data-format=LEI16@22050", "-f", "-")
	cmd.Stdin = strings.NewReader(text + "\n")
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, unavailable
	}
	audio, err := os.Open(path)
	if err != nil {
		return nil, unavailable
	}
	defer audio.Close()
	raw, err := io.ReadAll(io.LimitReader(audio, maxPCM+65536))
	if err != nil {
		return nil, unavailable
	}
	if out := parse(raw); out != nil {
		return out, nil
	}
	return nil, unavailable
}

// macOS may insert a large FLLR chunk. Return only the PCM in canonical WAV.
func parse(raw []byte) []byte {
	if len(raw) < 44 || string(raw[:4]) != "RIFF" || string(raw[8:12]) != "WAVE" {
		return nil
	}
	format := false
	for b := raw[12:]; len(b) >= 8; {
		n := int(binary.LittleEndian.Uint32(b[4:8]))
		if n < 0 || n > len(b)-8 {
			return nil
		}
		chunk := b[8 : 8+n]
		switch string(b[:4]) {
		case "fmt ":
			format = n >= 16 && binary.LittleEndian.Uint16(chunk) == 1 && binary.LittleEndian.Uint16(chunk[2:]) == 1 && binary.LittleEndian.Uint32(chunk[4:]) == 22050 && binary.LittleEndian.Uint16(chunk[14:]) == 16
		case "data":
			if format {
				return wav(chunk, 22050)
			}
			return nil
		}
		b = b[8+n:]
		if n%2 == 1 && len(b) > 0 {
			b = b[1:]
		}
	}
	return nil
}

func wav(pcm []byte, rate uint32) []byte {
	if len(pcm) == 0 || len(pcm) > maxPCM || len(pcm)%2 != 0 {
		return nil
	}
	voiced := false
	for i := 0; i < len(pcm); i += 2 {
		v := int16(binary.LittleEndian.Uint16(pcm[i:]))
		if v > 32 || v < -32 {
			voiced = true
			break
		}
	}
	if !voiced {
		return nil
	}
	out := make([]byte, 44+len(pcm))
	copy(out, "RIFF")
	put := binary.LittleEndian.PutUint32
	put(out[4:], uint32(len(out)-8))
	copy(out[8:], "WAVEfmt ")
	put(out[16:], 16)
	put(out[20:], 0x00010001)
	put(out[24:], rate)
	put(out[28:], rate*2)
	put(out[32:], 0x00100002)
	copy(out[36:], "data")
	put(out[40:], uint32(len(pcm)))
	copy(out[44:], pcm)
	return out
}
