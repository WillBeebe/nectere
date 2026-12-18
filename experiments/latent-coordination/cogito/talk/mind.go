//go:build ignore

// Build mind.go and pointer.go together from the Fari wire module.
// One process owns one conversation. Names never cross this boundary.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"os"
	"slices"

	"github.com/WillBeebe/fari/wire/score"
	"github.com/WillBeebe/fari/wire/stream"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	vocabulary = "cogitamus/talk/v1/uint16/focus=0/entities=100..65535/" +
		"1..19=put,where,why,forget,reset,inside,is,recap,hello,retry,repeat,help,thanks,ambiguous,choose,set,get,remove,attributes/" +
		"20..22=put-relative,is-relative,list-relative/relations=0:in,1:on,2:under,3:beside,4:attribute/" +
		"101..123=put,chain,proof,unknown,forgot,reset,inside,recap,yes,no,cycle,no-proof,hello,retry,help,thanks,full,which,set,value,absent,removed,attributes/" +
		"126..132=put-relative,chain-relative,proof-relative,yes-relative,no-relative,list-relative,recap-relative"
	firstID  = 100
	capacity = 64
)

type words = []uint16
type memory = map[uint16]uint16

type endpoint struct {
	key    nex.Identity
	pub    nex.Public
	stream *stream.Stream
}

func pair() ([2]endpoint, error) {
	var peers [2]endpoint
	var err error
	for i := range peers {
		peers[i].key, err = nex.NewIdentity()
		if err != nil {
			return peers, err
		}
		peers[i].pub, err = peers[i].key.Public()
		if err != nil {
			return peers, err
		}
	}
	for i := range peers {
		peers[i].stream, err = stream.NewV1("cogitamus-talk", nex.Hash(vocabulary), peers[0].pub, peers[1].pub)
		if err != nil {
			return peers, err
		}
	}
	return peers, nil
}

// Sign only the tokens actually recovered from the Fari score. The receiving
// replica independently checks the envelope against its conversation prefix.
func send(from, to endpoint, kind string, tokens words, ref string) (stream.Frame, error) {
	var pcm bytes.Buffer
	if err := score.WriteTokens(&pcm, tokens); err != nil {
		return stream.Frame{}, err
	}
	heard, err := score.ReadTokens(bytes.NewReader(pcm.Bytes()))
	if err != nil {
		return stream.Frame{}, err
	}
	if !slices.Equal(heard, tokens) {
		return stream.Frame{}, errors.New("Fari score mismatch")
	}
	seq, sender := to.stream.Count()+1, from.pub.ID()
	packet, sent, err := from.stream.SignAs(sender, from.key, kind, heard, ref)
	if err != nil {
		return stream.Frame{}, err
	}
	got, err := to.stream.Open(sender, packet)
	if err != nil {
		return stream.Frame{}, err
	}
	if got.ID != sent.ID || got.Sender != sender || got.Kind != kind || got.Seq != seq ||
		got.ReplyTo != ref || !slices.Equal(got.Tokens, tokens) || got.Root != sent.Root {
		return stream.Frame{}, errors.New("Fari endpoints disagree")
	}
	return got, nil
}

type choice struct {
	question   string // verified which frame ID
	command    words
	slot       uint16
	candidates words
}

type mind struct {
	edges, relations, attributes memory
	focus                        uint16
	proof                        path
	previous                     words
	pending                      *choice
}

func newMind() mind {
	return mind{edges: make(memory), relations: make(memory), attributes: make(memory)}
}

func pairs(table memory) [][2]uint16 {
	out := make([][2]uint16, 0, len(table))
	for _, k := range slices.Sorted(maps.Keys(table)) {
		out = append(out, [2]uint16{k, table[k]})
	}
	return out
}

func (m *mind) recap(profileOnly bool) words {
	withRelations := !profileOnly && len(m.relations) > 0
	out := words{108}
	if profileOnly {
		out[0] = 123
	} else {
		if withRelations {
			out[0] = 132
		}
		for _, edge := range pairs(m.edges) {
			out = append(out, edge[0])
			if withRelations {
				out = append(out, m.relations[edge[0]])
			}
			out = append(out, edge[1])
		}
	}
	for _, attr := range pairs(m.attributes) {
		out = append(out, attr[0])
		if withRelations {
			out = append(out, 4)
		}
		out = append(out, attr[1])
	}
	return out
}

// Evidence alternates entity, relation, entity. Recording relations in the
// proof keeps explanations tied to the precise edges used by the answer.
type path []uint16

func (m *mind) chain(item uint16) path {
	p := path{item}
	for {
		place, ok := nextPlace(m.edges, item)
		if !ok {
			return p
		}
		p = append(p, m.relations[item], place)
		item = place
	}
}

// Only containment may be inferred from an outer edge. An object on a shelf
// in a room is in the room. A box on that shelf needn't put its contents on it.
func (p path) matches(place, rel uint16) bool {
	if rel != 0 {
		return len(p) >= 3 && p[1] == rel && p[2] == place
	}
	for i := 2; i < len(p); i += 2 {
		if p[i-1] == 0 && p[i] == place {
			return true
		}
	}
	return false
}

func (p path) reply(simple, spatial uint16) words {
	out := words{simple, p[0]}
	for i := 2; i < len(p); i += 2 {
		if p[i-1] != 0 {
			return append(words{spatial}, p...)
		}
		out = append(out, p[i])
	}
	return out
}

func arity(op uint16) int {
	switch op {
	case 1, 7, 20, 21:
		return 2
	case 2, 4, 6, 22:
		return 1
	default:
		return 0
	}
}

func spatial(op uint16) bool   { return op >= 20 && op <= 22 }
func validRel(rel uint16) bool { return rel >= 1 && rel <= 3 }

// [14, op, slot, arg1, arg2, optional relation, choices...] keeps the command unresolved
// until exactly one of the offered identifiers is selected.
func (m *mind) ask(t words) words {
	if len(t) < 7 {
		return words{114}
	}
	n, slot := arity(t[1]), t[2]
	if slot == 0 || int(slot) > n || t[2+slot] != 0 || (n == 1 && t[4] != 0) {
		return words{114}
	}
	for _, id := range t[3:5] {
		if id != 0 && id < firstID {
			return words{114}
		}
	}
	command := append(words{t[1]}, t[3:3+n]...)
	candidates := t[5:]
	if spatial(t[1]) {
		if len(t) < 8 || !validRel(t[5]) {
			return words{114}
		}
		command = append(command, t[5])
		candidates = t[6:]
	}
	seen := make(map[uint16]bool)
	for _, id := range candidates {
		if id < firstID || seen[id] {
			return words{114}
		}
		seen[id] = true
	}
	m.pending = &choice{command: command, slot: slot, candidates: candidates}
	return append(words{118}, candidates...)
}

func (m *mind) location(t words) words {
	var rel uint16
	if spatial(t[0]) {
		if len(t) != 2+arity(t[0]) || !validRel(t[len(t)-1]) {
			return words{114}
		}
		rel, t = t[len(t)-1], t[:len(t)-1]
	}
	if len(t) != 1+arity(t[0]) {
		return words{114}
	}
	var args [2]uint16
	for i, id := range t[1:] {
		if id != 0 && id < firstID {
			return words{114}
		}
		if id == 0 {
			id = m.focus
		}
		args[i] = id
	}
	item, place := args[0], args[1]
	if item == 0 || (len(t) == 3 && place == 0) {
		return words{104, 0}
	}
	m.focus = item
	switch t[0] {
	case 1, 20:
		// Relation codes are below firstID, so only entities can match.
		if slices.Contains(m.chain(place), item) {
			return words{111, item, place}
		}
		old, exists := m.edges[item]
		if !exists && len(m.edges) >= capacity {
			return words{117}
		}
		m.edges[item] = place
		if rel != 0 {
			m.relations[item] = rel
			return words{126, item, place, old, rel}
		}
		delete(m.relations, item)
		return words{101, item, place, old}
	case 2, 7, 21:
		p := m.chain(item)
		if len(p) == 1 {
			return words{104, item}
		}
		m.proof = p
		if t[0] == 2 {
			return p.reply(102, 127)
		}
		if p.matches(place, rel) {
			return p.reply(109, 129)
		}
		return p.reply(110, 130)
	case 4:
		if _, ok := m.edges[item]; !ok {
			return words{104, item}
		}
		delete(m.edges, item)
		delete(m.relations, item)
		return words{105, item}
	case 6, 22:
		list := words{107, item}
		if rel != 0 {
			list = words{131, item, rel}
		}
		for _, k := range slices.Sorted(maps.Keys(m.edges)) {
			if m.chain(k).matches(item, rel) {
				list = append(list, k)
			}
		}
		return list
	}
	return words{114}
}

func (m *mind) attribute(t words) words {
	if (t[0] == 16 && len(t) != 3) || (t[0] != 16 && len(t) != 2) {
		return words{114}
	}
	for _, id := range t[1:] {
		if id < firstID {
			return words{114}
		}
	}
	key := t[1]
	value, ok := nextPlace(m.attributes, key)
	if t[0] == 16 {
		if !ok && len(m.attributes) >= capacity {
			return words{117}
		}
		m.attributes[key] = t[2]
		return words{119, key, t[2], value}
	}
	if !ok {
		return words{121, key}
	}
	if t[0] == 18 {
		delete(m.attributes, key)
		return words{122, key}
	}
	return words{120, key, value}
}

func (m *mind) answer(in stream.Frame) words {
	t := in.Tokens
	pending := m.pending
	m.pending = nil
	// An explanation or repeat can keep using the preceding answer. All
	// other turns either establish fresh evidence or leave no proof.
	if len(t) != 1 || (t[0] != 3 && t[0] != 11) {
		m.proof = nil
	}
	switch t[0] {
	case 1, 2, 4, 6, 7, 20, 21, 22:
		return m.location(t)
	case 14:
		return m.ask(t)
	case 15:
		if pending == nil || in.Kind != "clarify" || in.ReplyTo != pending.question ||
			len(t) != 2 || !slices.Contains(pending.candidates, t[1]) {
			return words{114}
		}
		pending.command[pending.slot] = t[1]
		return m.location(pending.command)
	case 16, 17, 18:
		return m.attribute(t)
	}
	if len(t) != 1 {
		return words{114}
	}
	switch t[0] {
	case 3:
		if len(m.proof) == 0 {
			return words{112}
		}
		return m.proof.reply(103, 128)
	case 5:
		*m = newMind()
		return words{106}
	case 8:
		return m.recap(false)
	case 9:
		return words{113}
	case 11:
		if len(m.previous) > 0 {
			m.pending = pending
			return m.previous
		}
	case 12:
		return words{115}
	case 13:
		return words{116}
	case 19:
		return m.recap(true)
	}
	return words{114}
}

type reply struct {
	Turn       int         `json:"turn"`
	Heard      words       `json:"heard"`
	Tokens     words       `json:"tokens"`
	Verified   bool        `json:"verified"`
	Root       string      `json:"root,omitempty"`
	Facts      [][2]uint16 `json:"facts"`
	Relations  [][2]uint16 `json:"relations"`
	Attributes [][2]uint16 `json:"attributes"`
	Error      string      `json:"error,omitempty"`
}

func (m *mind) exchange(peers [2]endpoint, tokens words, result *reply) error {
	kind, ref := "say", ""
	if m.pending != nil && tokens[0] == 15 {
		kind, ref = "clarify", m.pending.question
	}
	in, err := send(peers[0], peers[1], kind, tokens, ref)
	if err != nil {
		return err
	}
	answer := m.answer(in)
	kind = "refer"
	if m.pending != nil {
		kind = "which"
	}
	out, err := send(peers[1], peers[0], kind, answer, in.ID)
	if err != nil {
		return err
	}
	if m.pending != nil {
		m.pending.question = out.ID
	}
	m.previous = out.Tokens
	result.Heard, result.Tokens = in.Tokens, out.Tokens
	result.Root, result.Verified = out.Root[:16], true
	return nil
}

func parse(line []byte) words {
	// Reject null elements, which encoding/json would turn into focus tokens.
	if !json.Valid(line) || bytes.Contains(line, []byte("null")) {
		return nil
	}
	d := json.NewDecoder(bytes.NewReader(line))
	start, _ := d.Token()
	key, _ := d.Token()
	var tokens words
	if start != json.Delim('{') || key != "tokens" || d.Decode(&tokens) != nil ||
		d.More() || len(tokens) == 0 || len(tokens) > stream.MaxTokensV1 {
		return nil
	}
	return tokens
}

func main() {
	out := json.NewEncoder(os.Stdout)
	peers, err := pair()
	if err != nil {
		out.Encode(reply{Error: err.Error()})
		return
	}
	m := newMind()
	in := bufio.NewReaderSize(os.Stdin, 64<<10)
	for turn := 1; ; turn++ {
		line, readErr := in.ReadSlice('\n')
		if readErr == io.EOF && len(line) == 0 {
			return
		}
		if readErr == bufio.ErrBufferFull {
			line = nil
			for readErr == bufio.ErrBufferFull {
				_, readErr = in.ReadSlice('\n')
			}
		}
		result := reply{Turn: turn}
		if tokens := parse(line); tokens == nil {
			m.pending, m.previous, m.proof = nil, nil, nil
			result.Error = "expected one tokens field with 1..4096 unsigned 16-bit integers"
		} else if err := m.exchange(peers, tokens, &result); err != nil {
			// The replicas may no longer agree after a delivery failure.
			result.Error = err.Error()
			out.Encode(result)
			return
		}
		result.Facts, result.Relations, result.Attributes = pairs(m.edges), pairs(m.relations), pairs(m.attributes)
		if out.Encode(result) != nil || readErr != nil {
			return
		}
	}
}
