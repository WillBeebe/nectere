package comlinkbridge

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"strings"
	"testing"
	"time"
)

func FuzzParseWorkerReportReply(f *testing.F) {
	f.Add(`{"summary":"ok","content":"full report","outcome":"completed"}`)
	f.Add("Here is the report:\n```json\n{\n  \"summary\": \"multi-line\",\n  \"content\": \"body\",\n  \"outcome\": \"completed\"\n}\n```")
	f.Add("{not valid json")
	f.Add("plain text summary\nline 2\nline 3")
	f.Add("")
	f.Add("{\n\"summary\": \"unterminated")

	f.Fuzz(func(t *testing.T, reply string) {
		content, summary, outcome := parseWorkerReportReply(reply)
		if summary == "{" && strings.TrimSpace(reply) != "{" {
			t.Fatalf("Mesh Bug #4 regression: summary fell back to bare '{' on input %q", reply)
		}
		_ = content
		_ = outcome
	})
}

func FuzzChunkReassembler(f *testing.F) {
	f.Add([]byte("hello world chunk payload"), 1, 0)
	f.Add(bytes.Repeat([]byte("A"), 2048), 4, 1)
	f.Add([]byte{}, 1, 0)
	f.Add([]byte{0x00, 0xff, 0xde, 0xad}, 2, 1)

	f.Fuzz(func(t *testing.T, payload []byte, total int, reverse int) {
		if total < 1 {
			total = 1
		}
		if total > 8 {
			total = 8
		}
		if len(payload) > 64<<10 {
			payload = payload[:64<<10]
		}
		prevPoison := chunkPoolPoisonOnRelease.Swap(true)
		defer chunkPoolPoisonOnRelease.Store(prevPoison)

		r, err := NewChunkReassembler(t.TempDir(), 256<<10, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()

		sum := sha256.Sum256(payload)
		hexSum := hex.EncodeToString(sum[:])

		chunkSize := (len(payload) + total - 1) / total
		if chunkSize == 0 {
			total = 1
		}
		indices := make([]int, total)
		for i := range indices {
			indices[i] = i
		}
		if reverse&1 == 1 {
			for i, j := 0, len(indices)-1; i < j; i, j = i+1, j-1 {
				indices[i], indices[j] = indices[j], indices[i]
			}
		}

		var got []byte
		var done bool
		for _, idx := range indices {
			start := idx * chunkSize
			end := start + chunkSize
			if start > len(payload) {
				start = len(payload)
			}
			if end > len(payload) {
				end = len(payload)
			}
			frame := ChunkFrame{
				TransferID:  "fuzz-xfer-1",
				Kind:        "artifact",
				TotalSHA256: hexSum,
				Index:       idx,
				Total:       total,
				DataB64:     base64.StdEncoding.EncodeToString(payload[start:end]),
			}
			ack, data, complete, err := r.Receive(frame)
			if err != nil {
				t.Fatalf("Receive(%d/%d): %v", idx, total, err)
			}
			if complete {
				got = data
				done = true
				if !ack.Complete {
					t.Fatalf("ack.Complete=false when complete=true")
				}
			}
		}
		if !done {
			t.Fatalf("reassembly did not complete after all %d chunks", total)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("reassembled payload mismatch (possible pool poisoning/aliasing): got %d bytes want %d", len(got), len(payload))
		}
	})
}
