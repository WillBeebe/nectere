//go:build ignore

// Run as a named file from the sibling Fari wire module (see run.sh).
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"runtime"
	"slices"
	"syscall"
	"time"

	"github.com/WillBeebe/fari/wire/score"
)

const warmups = 256
const loops = 10000

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func cpuNS() int64 {
	var usage syscall.Rusage
	check(syscall.Getrusage(syscall.RUSAGE_SELF, &usage))
	return usage.Utime.Nano() + usage.Stime.Nano()
}

func stats(ns []int64) map[string]int64 {
	slices.Sort(ns)
	return map[string]int64{"p50_ns": ns[len(ns)/2-1], "p95_ns": ns[len(ns)*95/100-1]}
}

func measure(filename string, tokens []uint16) map[string]any {
	var buf bytes.Buffer
	check(score.WriteTokens(&buf, tokens))
	check(os.WriteFile(filename, buf.Bytes(), 0600))
	raw, err := os.ReadFile(filename)
	check(err)
	got, err := score.ReadTokens(bytes.NewReader(raw))
	check(err)
	if !slices.Equal(got, tokens) {
		panic("round trip mismatch")
	}

	// Tiny WriteTokens files use a canonical 44-byte PCM header.
	u16, u32 := binary.LittleEndian.Uint16, binary.LittleEndian.Uint32
	if len(raw) < 44 || string(raw[:4]) != "RIFF" || string(raw[36:40]) != "data" ||
		u16(raw[20:]) != 1 || u16(raw[22:]) != 2 || u32(raw[24:]) != 32000 ||
		u16(raw[32:]) != 4 || u16(raw[34:]) != 16 || int(u32(raw[40:])) != len(raw)-44 {
		panic("unexpected WAV profile")
	}
	peak := 0
	for i := 44; i < len(raw); i += 2 {
		x := int(int16(u16(raw[i:])))
		peak = max(peak, x, -x)
	}
	frames := (len(raw) - 44) / 4
	if frames != 256*len(tokens) || peak == 0 || peak > 8192 {
		panic("unexpected duration or level")
	}
	changed := bytes.Clone(raw)
	changed[44] ^= 1
	for _, bad := range [][]byte{changed, raw[:len(raw)-1]} {
		if _, err := score.ReadTokens(bytes.NewReader(bad)); err == nil {
			panic("bad sample accepted")
		}
	}

	enc, dec, total := make([]int64, loops), make([]int64, loops), make([]int64, loops)
	var start int64
	for i := -warmups; i < loops; i++ {
		if i == 0 {
			start = cpuNS()
		}
		buf.Reset()
		t0 := time.Now()
		check(score.WriteTokens(&buf, tokens))
		t1 := time.Now()
		v, err := score.ReadTokens(bytes.NewReader(buf.Bytes()))
		t2 := time.Now()
		check(err)
		if !slices.Equal(v, tokens) {
			panic("loop mismatch")
		}
		if i >= 0 {
			enc[i] = t1.Sub(t0).Nanoseconds()
			dec[i] = t2.Sub(t1).Nanoseconds()
			total[i] = t2.Sub(t0).Nanoseconds()
		}
	}
	cpu := cpuNS() - start
	return map[string]any{
		"file": filename, "sha256": fmt.Sprintf("%x", sha256.Sum256(raw)), "bytes": len(raw),
		"input": tokens, "recovered": got, "frames": frames, "audio_ms": float64(frames) * 1000 / float64(u32(raw[24:])),
		"peak_dbfs":                  math.Round(200*math.Log10(float64(peak)/32768)) / 10,
		"rejected_single_bit_change": true, "rejected_truncation": true,
		"encode_wall": stats(enc), "decode_wall": stats(dec), "roundtrip_wall": stats(total),
		"loop_cpu_ns_per_roundtrip": float64(cpu) / loops,
	}
}

func main() {
	runtime.GOMAXPROCS(1)
	lesson := measure("lesson.wav", []uint16{3, 7, 2})
	answer := measure("answer.wav", []uint16{2})
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	check(enc.Encode(map[string]any{
		"fari_revision": os.Args[1], "go": runtime.Version(), "platform": runtime.GOOS + "/" + runtime.GOARCH,
		"gomaxprocs": 1, "warmups": warmups, "iterations": loops, "format": "32000 Hz stereo PCM16LE",
		"lesson": lesson, "answer": answer,
	}))
}
