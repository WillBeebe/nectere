package meaning

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/binary"
	"fmt"
	"math"
	"strings"
	"sync"
)

// Entities are copied, never assigned a learned embedding. Only grammatical
// cues are represented, once by presence and once by initial position.
const cues = "the in on at inside under above below near beside next by behind into onto from to with within is are was were be been has have had holds holding carries carrying keeps keeping owns got took left stored put leave keep placed set moved hid dropped gave handed passed lent sent loaned returned give hand pass lend send return will going plans plan intends wants promised might may could would said brother sister father mother parent daughter son child friend partner wife husband uncle aunt cousin boss manager colleague coworker dad mom roommate where who what why how when whose did do does know find locate contains tell remember me about show history before previously last earlier used forget remove delete erase undo back cancel yes correct right sure confirm no nope wrong deny stop hey hello yeah yep underneath against outside over thanks if and that's it that"

var labels = [...]string{"unknown", "locate", "has", "give", "plan", "relation", "where", "who", "what", "why", "forget", "undo", "confirm", "deny", "history"}

const (
	width   = 24
	inputs  = 321
	outputs = len(labels)
)

type network struct {
	Embedding [inputs][width]float32
	Output    [outputs][width]float32
}

//go:embed intent.f32
var artifact []byte

var frozen = func() (n network) {
	if len(artifact) != binary.Size(n) || binary.Read(bytes.NewReader(artifact), binary.LittleEndian, &n) != nil {
		panic("invalid embedded intent network")
	}
	return
}()

var fingerprintOnce = sync.OnceValue(func() string {
	h := sha256.New()
	fmt.Fprintln(h, cues, labels, width)
	h.Write(artifact)
	return fmt.Sprintf("%x", h.Sum(nil))
})

// Fingerprint identifies the frozen classifier, including its input and output vocabulary.
func Fingerprint() string {
	return fingerprintOnce()
}

var cueIndex = func() map[string]int {
	words := strings.Fields(cues)
	if len(words)*2 >= inputs {
		panic("too many cues")
	}
	idx := map[string]int{}
	for i, w := range words {
		idx[w] = 1 + 2*i
	}
	return idx
}()

func features(sentence string) []int {
	active := []int{0}
	var seen [inputs]bool
	for i, w := range strings.Fields(strings.ToLower(sentence)) {
		if id, ok := cueIndex[w]; ok && !seen[id] {
			active = append(active, id)
			if i == 0 {
				active = append(active, id+1)
			}
			seen[id] = true
		}
	}
	return active
}

func (n *network) predict(active []int) (hidden [width]float64, probs [outputs]float64, best int) {
	for _, id := range active {
		for j, v := range n.Embedding[id] {
			hidden[j] += float64(v)
		}
	}
	for j, x := range hidden {
		hidden[j] = math.Tanh(x)
	}
	for k, row := range n.Output {
		for j, x := range row {
			probs[k] += float64(x) * hidden[j]
		}
		if probs[k] > probs[best] {
			best = k
		}
	}
	peak := probs[best]
	var z float64
	for k, x := range probs {
		probs[k] = math.Exp(x - peak)
		z += probs[k]
	}
	for k := range probs {
		probs[k] /= z
	}
	return
}
