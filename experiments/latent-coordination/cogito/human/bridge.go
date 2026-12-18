//go:build ignore

// Build this file by absolute path from Fari's wire module. One JSON line
// supplies {"tokens":[3,7],"wave":true} or {"wav":"<base64>"}. The reply
// always reports tokens recovered from PCM. These are unsigned payloads.
package main

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/json"
	"io"
	"os"

	"github.com/WillBeebe/fari/wire/limits"
	"github.com/WillBeebe/fari/wire/score"
)

type reply struct {
	Tokens []uint16 `json:"tokens,omitempty"`
	WAV    []byte   `json:"wav,omitempty"`
	Error  string   `json:"error,omitempty"`
}

func handle(line []byte) reply {
	bad := reply{Error: "expected tokens with optional wave flag, or a base64 wav"}
	if !json.Valid(line) {
		return bad
	}
	dec := json.NewDecoder(bytes.NewReader(line))
	if start, _ := dec.Token(); start != json.Delim('{') {
		return bad
	}
	var raw json.RawMessage
	var wave *bool
	var wav *string
	for dec.More() {
		key, _ := dec.Token()
		switch key {
		case "tokens":
			if raw != nil || dec.Decode(&raw) != nil {
				return bad
			}
		case "wave":
			if wave != nil || dec.Decode(&wave) != nil || wave == nil {
				return bad
			}
		case "wav":
			if wav != nil || dec.Decode(&wav) != nil || wav == nil {
				return bad
			}
		default:
			return bad
		}
	}

	var pcm []byte
	if wav != nil {
		if raw != nil || wave != nil || *wav == "" {
			return bad
		}
		var err error
		pcm, err = base64.StdEncoding.Strict().DecodeString(*wav)
		if err != nil {
			return reply{Error: "invalid base64 wav"}
		}
	} else {
		// encoding/json would silently turn a null array element into token 0.
		var tokens []uint16
		if bytes.Contains(raw, []byte("null")) || json.Unmarshal(raw, &tokens) != nil ||
			len(tokens) == 0 || len(tokens) > limits.FrameV1 {
			return reply{Error: "expected 1 to 4096 unsigned 16-bit tokens"}
		}
		var buf bytes.Buffer
		if err := score.WriteTokens(&buf, tokens); err != nil {
			return reply{Error: err.Error()}
		}
		pcm = buf.Bytes()
	}
	decoded, err := score.ReadTokens(bytes.NewReader(pcm))
	if err != nil {
		return reply{Error: err.Error()}
	}
	if len(decoded) == 0 || len(decoded) > limits.FrameV1 {
		return reply{Error: "expected 1 to 4096 tokens in wav"}
	}
	result := reply{Tokens: decoded}
	if wave != nil && *wave {
		result.WAV = pcm
	}
	return result
}

func main() {
	// A full 4096-token frame is just under 5.34 MiB in base64.
	in := bufio.NewReaderSize(os.Stdin, 6<<20)
	out := bufio.NewWriter(os.Stdout)
	enc := json.NewEncoder(out)
	for {
		line, err := in.ReadSlice('\n')
		if err == io.EOF && len(line) == 0 {
			return
		}
		var result reply
		if err == bufio.ErrBufferFull {
			// Discard only this oversized line so a batch can continue.
			for err == bufio.ErrBufferFull {
				_, err = in.ReadSlice('\n')
			}
			result.Error = "request exceeds 6 MiB"
		} else if err != nil && err != io.EOF {
			result.Error = err.Error()
		} else {
			result = handle(line)
		}
		if enc.Encode(result) != nil || out.Flush() != nil || err != nil {
			return
		}
	}
}
