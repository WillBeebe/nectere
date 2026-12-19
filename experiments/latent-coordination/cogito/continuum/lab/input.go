package main

import (
	"context"
	"encoding/binary"
	"math"
	"strings"
)

// A microphone may be tens of dB quieter than a generated clip. Track a
// decaying peak on whole 20 ms frames so network batching cannot affect
// the gain. Never attenuate ordinary input or boost by more than 24 dB.
type microphone struct {
	peak   float64
	remote bool
	review bool
	pcm    []byte
}

func (m *microphone) prepare(pcm []byte) {
	for frame := range len(pcm) / 640 {
		data := pcm[frame*640:][:640]
		m.peak *= .98
		for i := 0; i < len(data); i += 2 {
			m.peak = max(m.peak, math.Abs(float64(int16(binary.LittleEndian.Uint16(data[i:])))))
		}
		gain := min(16, .12*32768/max(m.peak, 1))
		if gain <= 1 {
			continue
		}
		for i := 0; i < len(data); i += 2 {
			sample := int16(binary.LittleEndian.Uint16(data[i:]))
			binary.LittleEndian.PutUint16(data[i:], uint16(int16(math.Round(float64(sample)*gain))))
		}
	}
	if m.remote {
		m.pcm = append(m.pcm, pcm...)
	}
}

type finalRecognizer interface {
	Transcribe(context.Context, []byte) (string, error)
}

// Keep the recognizer's English intact, including negation, names, and
// question marks. Only collapse whitespace before showing or interpreting it.
func transcript(s string) string { return strings.Join(strings.Fields(s), " ") }
