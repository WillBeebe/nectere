package meaning

import (
	"bytes"
	"encoding/binary"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"
)

// Each expansion pairs a synthetic world event with ways of verbalizing it.
// No dialogue history or evaluation phrases enter the optimizer.
var examples = []struct{ label, phrases string }{
	{"locate", "my X is in the Y|the X are on my Y|X is inside Y|X is under the Y|X is underneath my Y|X is against Y|X is outside the Y|X is over the Y|X is above Y|X is below the Y|X is within the Y|X is in front of Y|X is near the Y|X is behind Y|X was in Y|my X were beside Y|X is next to the Y|X is by Y|I put the X in the Y|I left my X at the Y|A moved the X to Y|A keeps the X in Y|I placed X onto the Y|A stored the X in the Y|I set X on Y|A hid my X under Y|I dropped the X by the Y|X is at Y|X might be in Y|it is on Y|they are in the Y|I moved it into Y|I left them on the Y|I moved X to the Y"},
	{"has", "A has the X|A holds my X|A is holding my X|A carries X|A is carrying X|I have the X|A keeps X|A took my X|A owns X|my X is with A|the X are with A|A has my X with him|she has the X|I have it|A got the X|A had my X|I left my X with A|A has them"},
	{"give", "A gave the X to B|A handed my X to B|A lent B my X|I gave B the X|A sent the X to B|I passed X to B|A loaned the X to B|I returned my X to B|I gave it to B|she lent him the X|A gave me my X|A has given my X to B|A passed B the X"},
	{"plan", "A will give the X to B|I will hand my X to B|A plans to give B the X|I plan to lend my X to B|A wants to pass the X to B|I am going to give the X to B|A intends to send my X to B|A promised to return the X to B|A might give my X to B|A is going to give B the X|I will give it to B|she will give them to him|A said she would give my X to B"},
	{"relation", "A is B's R|B's R is A|A is my R|my R is A|A is the R of B|A is his R|A is her R"},
	{"where", "where is my X|where are the X|where did I put the X|where did I leave my X|where is it|where are they|where was the X last seen|where does A keep the X|where can I find my X|where did A put X|where is the X now|do you know where my X is|can you tell me where my X is|find my X|locate the X"},
	{"who", "who has the X|who is carrying my X|who did I give the X to|who is holding the X|who holds my X|who owns my X|who is A|who is A's R|who is my R|who took my X|who has it|who is my X with|who did I lend X to"},
	{"what", "what is in the Y|what does A have|what is on Y|what is behind the Y|what is near Y|what is inside Y|what do you know about A|tell me about the X|what is A holding|what did I give to B|what is under Y|what do you remember about A|what is at Y|what is with A|what does A carry|what is my X"},
	{"why", "why|why is my X there|why is it there|why are they there|why do you think that|how do you know|why is my X in Y|how do you know that|why does A have X|how do you know where my X is|what is your source"},
	{"forget", "forget the X|forget about A|forget where my X is|remove the X|delete my X|erase the X|forget it|forget that"},
	{"undo", "undo|undo that|undo the last change|go back|take that back|cancel that|undo my last statement"},
	{"confirm", "yes|yes that is correct|that is right|correct|right|sure|confirm|yes please|yes that is it|yeah|yep"},
	{"deny", "no|nope|no that is wrong|wrong|that is wrong|deny|cancel|no thanks"},
	{"history", "where was my X|where were the X|where did I keep my X before|where was the X before|history of A|show history of X|where did my X used to be|who had my X|what happened to X|where was it earlier|where was my X previously|show me the history of A|when did I move X"},
	{"unknown", "hello|hey|thanks|stop|tell me a joke|I like X|is X in Y|did I leave X in Y|I wonder if X is in the Y|what is the weather|how are you|what time is it|how are things|who knows|if A has my X|I have to go|I am in a hurry|I wonder|this is fun|I think so|can you help|let us chat|great|A likes X|what do you think|can I go|A wants X|I forgot"},
}

type item struct {
	x []int
	y int
}

func corpus() []item {
	var out []item
	relations := strings.Fields("brother sister father mother parent daughter son child friend partner wife husband uncle aunt cousin boss manager colleague coworker dad mom roommate")
	for _, group := range examples {
		for _, phrase := range strings.Split(group.phrases, "|") {
			for i, r := range relations {
				replace := strings.NewReplacer("X", []string{"keys", "red scarf", "sketchbook", "gym shoes"}[i%4], "Y", []string{"blue bag", "office", "car"}[i%3], "A", []string{"Luz", "Matteo"}[i%2], "B", "Vik", "R", r)
				out = append(out, item{features(replace.Replace(phrase)), slices.Index(labels[:], group.label)})
			}
		}
	}
	return out
}

func fit(data []item) network {
	var n network
	rng := rand.New(rand.NewPCG(82, 19))
	for k := range n.Output {
		for j := range n.Output[k] {
			n.Output[k][j] = float32(rng.Float64()*.2 - .1)
		}
	}
	for epoch := range 12 {
		rng.Shuffle(len(data), func(i, j int) { data[i], data[j] = data[j], data[i] })
		lr := .05 / (1 + .12*float64(epoch))
		for _, item := range data {
			h, p, _ := n.predict(item.x)
			p[item.y]--
			var delta [width]float64
			for k, d := range p {
				for j, w := range n.Output[k] {
					delta[j] += float64(w) * d
					n.Output[k][j] -= float32(lr * d * h[j])
				}
			}
			for _, i := range item.x {
				for j, d := range delta {
					n.Embedding[i][j] -= float32(lr * d * (1 - h[j]*h[j]))
				}
			}
		}
	}
	return n
}

// Regenerate only on explicit request. Re-run tests after embedding the new artifact.
func TestFit(t *testing.T) {
	data := corpus()
	n := fit(data)
	var b bytes.Buffer
	if err := binary.Write(&b, binary.LittleEndian, n); err != nil {
		t.Fatal(err)
	}
	t.Logf("%d training samples, %d parameters", len(data), b.Len()/4)
	if os.Getenv("REFIT_MEANING") == "1" {
		if err := os.WriteFile("intent.f32", b.Bytes(), 0644); err != nil {
			t.Fatal(err)
		}
		return
	}
	// Different platforms may differ in the least significant bits of tanh.
	for _, x := range data {
		_, _, a := n.predict(x.x)
		_, _, b := frozen.predict(x.x)
		if a != b {
			t.Fatalf("prediction differs from frozen weights for %v", x)
		}
	}
}
