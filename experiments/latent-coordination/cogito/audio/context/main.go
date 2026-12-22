// Compare the same four lessons in signed, local Fari v1 teach exchanges.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nectere/v2/internal/faricore/limits"
	"github.com/WillBeebe/nexum/v3/decision"
	"github.com/WillBeebe/nexum/v3/nex"
)

const lessonVocab = "cogitamus/lessons/v1/2xteach/literal(x:0..7,y:0..7,label:0..2)"

type lesson [3]uint16

var rows = []lesson{{1, 0, 0}, {2, 0, 1}, {0, 6, 0}, {0, 7, 1}}

type counts struct {
	Frames       int   `json:"frames"`
	SourceBytes  int   `json:"text_utf8_bytes,omitempty"`
	Tokens       int   `json:"tokens"`
	RawBytes     int   `json:"uint16_bytes"`
	TokenArray   int   `json:"canonical_token_arrays_bytes"`
	EnvelopeOnly int   `json:"non_token_bytes"`
	Packets      []int `json:"signed_packet_bytes"`
	SignedBytes  int   `json:"signed_bytes"`
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func english(batch []lesson) string {
	lines := make([]string, len(batch))
	for i, t := range batch {
		lines[i] = fmt.Sprintf("At (%d,%d) choose %d.", t[0], t[1], t[2])
	}
	return strings.Join(lines, " ")
}

func encode(mode string, batch []lesson) ([]uint16, int) {
	var tokens []uint16
	switch mode {
	case "literal":
		for _, l := range batch {
			tokens = append(tokens, l[:]...)
		}
		return tokens, 0
	case "packed":
		// Hypothetical shared vocabulary, restricted to one or two 8×8×3 lessons.
		if len(batch) < 1 || len(batch) > 2 {
			panic("packed arity")
		}
		var value uint16
		for _, l := range batch {
			if l[0] > 7 || l[1] > 7 || l[2] > 2 {
				panic("out of range")
			}
			value = value*192 + (l[0]*8+l[1])*3 + l[2]
		}
		return []uint16{value}, 0
	case "json", "english":
		text := english(batch)
		if mode == "json" {
			text = string(must(json.Marshal(batch)))
			if len(batch) == 1 {
				text = string(must(json.Marshal(batch[0])))
			}
		}
		// Match the Nectere text mapping in internal/swarm/fari.go.
		for _, b := range []byte(text) {
			tokens = append(tokens, 0xfd00+uint16(b))
		}
		return tokens, len(text)
	default:
		panic(mode)
	}
}

func verifyPayload(mode string, batch []lesson, tokens []uint16) {
	switch mode {
	case "literal":
		for i, l := range batch {
			if !slices.Equal(l[:], tokens[i*3:i*3+3]) {
				panic("literal mismatch")
			}
		}
	case "packed":
		v := tokens[0]
		for i := len(batch) - 1; i >= 0; i-- {
			t := v % 192
			if (lesson{t / 24, (t / 3) % 8, t % 3}) != batch[i] {
				panic("packed mismatch")
			}
			v /= 192
		}
		if v != 0 {
			panic("noncanonical packed value")
		}
	case "english", "json":
		var b []byte
		for _, t := range tokens {
			if t>>8 != 0xfd {
				panic("invalid byte token")
			}
			b = append(b, byte(t))
		}
		if mode == "english" {
			if string(b) != english(batch) {
				panic("English mismatch")
			}
			return
		}
		if len(batch) == 1 {
			b = []byte("[" + string(b) + "]")
		}
		var got []lesson
		if json.Unmarshal(b, &got) != nil || !slices.Equal(got, batch) {
			panic("JSON mismatch")
		}
	default:
		panic(mode)
	}
}

type pair struct {
	key      nex.Identity
	teacher  nex.Public
	listener nex.Public
}

func (p pair) streams(call, vocab string) (*fari.Stream, *fari.Stream) {
	open := func() *fari.Stream { return must(fari.NewV1(call, nex.Hash(vocab), p.teacher, p.listener)) }
	return open(), open()
}

func measure(peers [2]pair, mode string, n int) counts {
	c := counts{}
	vocab := fmt.Sprintf("cogitamus/context/%s/%d-lessons-per-turn/v1", mode, n)
	if mode == "literal" && n == 1 {
		vocab = lessonVocab
	}
	for slot, p := range peers {
		tx, rx := p.streams(fmt.Sprintf("bytes-%s-%d-%d", mode, n, slot), vocab)
		for offset := 0; offset < 2; offset += n {
			i := 2*slot + offset
			batch := rows[i : i+n]
			payload, size := encode(mode, batch)
			packet, sent, err := tx.SignAs(p.teacher.ID(), p.key, "teach", payload, "")
			if err != nil {
				panic(err)
			}
			got := must(rx.Open(p.teacher.ID(), packet))
			if got.Kind != "teach" || got.Sender != p.teacher.ID() || got.Seq != 1+offset/n || got.ID != sent.ID ||
				got.ReplyTo != "" || !slices.Equal(got.Tokens, payload) || tx.Root() != rx.Root() {
				panic("failed verification")
			}
			verifyPayload(mode, batch, got.Tokens)
			var body struct {
				Tokens json.RawMessage `json:"tokens"`
			}
			if err := json.Unmarshal(packet, &body); err != nil {
				panic(err)
			}
			c.Frames++
			c.SourceBytes += size
			c.Tokens += len(payload)
			c.RawBytes += 2 * len(payload)
			c.TokenArray += len(body.Tokens)
			c.EnvelopeOnly += len(packet) - len(body.Tokens)
			c.Packets = append(c.Packets, len(packet))
			c.SignedBytes += len(packet)
		}
	}
	return c
}

func main() {
	listener := must(must(nex.NewIdentity()).Public())
	var peers [2]pair
	for i := range peers {
		key := must(nex.NewIdentity())
		peers[i] = pair{key, must(key.Public()), listener}
	}
	results := map[string]counts{}
	for _, mode := range []string{"literal", "json", "english", "packed"} {
		for _, n := range []int{1, 2} {
			results[fmt.Sprintf("%s_%d_frames", mode, 4/n)] = measure(peers, mode, n)
		}
	}
	jsonString := string(must(json.Marshal(rows)))
	out := map[string]any{
		"protocol": fari.ProtocolV1, "json": jsonString, "json_utf8_bytes": len(jsonString),
		"english": english(rows), "english_utf8_bytes": len(english(rows)),
		"limits": map[string]int{"frame_tokens": fari.MaxTokensV1, "assembled_tokens": fari.MaxStreamTokensV1,
			"signed_envelope_bytes": limits.V1.EnvelopeBytes, "circuit_decision_nodes": decision.MaxNodes},
		"measurements": results,
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(out); err != nil {
		panic(err)
	}
}
