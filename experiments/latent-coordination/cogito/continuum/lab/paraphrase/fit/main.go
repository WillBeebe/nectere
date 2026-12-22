// Command fit reads only the existing synthetic training generator.
package main

import (
	"crypto/sha256"
	"flag"
	"fmt"
	"log"
	"os"

	"github.com/WillBeebe/nectere/v2/cogitamus/phrasing"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/scale/corpus"
)

const seed = 73142

func main() {
	path := flag.String("out", "", "new compressed checkpoint path")
	initial := flag.Bool("initial", false, "reproduce the first cue filter")
	flag.Parse()
	if *path == "" {
		log.Fatal("specify -out")
	}
	examples := trainingSet()
	counts := map[string]int{}
	for _, e := range examples {
		counts[e.Op]++
	}
	fit := phrasing.Fit
	if *initial {
		fit = phrasing.FitInitial
	}
	weights, err := fit(seed, examples)
	if err != nil {
		log.Fatal(err)
	}
	if err = os.WriteFile(*path, weights, 0644); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%d training draws %v, %d bytes, sha256 %x\n", len(examples), counts, len(weights), sha256.Sum256(weights))
}

func trainingSet() []phrasing.Example {
	var examples []phrasing.Example
	for i, e := range corpus.Rich(seed, 32000) {
		if e.Time != "" {
			continue
		}
		switch e.Op {
		case "where", "locate", "unknown":
		default:
			if i%4 != 0 {
				continue
			}
			e.Op = "unknown"
		}
		examples = append(examples, phrasing.Example{Text: e.Text, Op: e.Op, Subject: e.Subject, Object: e.Object, Extra: e.Extra})
	}
	return examples
}
