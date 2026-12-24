// Command train-difficulty deterministically trains internal/cogitamus/difficulty/difficulty_v1.f32
// from pure-Go synthetic priors, JSON/NDJSON routing observations, and/or SQLite run history.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"

	_ "modernc.org/sqlite"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/training/difficultytrain"
)

func main() {
	log.SetFlags(0)
	var (
		bootstrap = flag.Bool("bootstrap", true, "include pure-Go deterministic synthetic bootstrap dataset")
		jsonPath  = flag.String("json", "", "optional JSON array or NDJSON observations path")
		dbPath    = flag.String("db", "", "optional SQLite run_history.db path")
		outPath   = flag.String("out", filepath.Join("internal", "cogitamus", "difficulty", "difficulty_v1.f32"), "output .f32 model artifact path")
		seed      = flag.Uint64("seed", difficultytrain.DefaultDifficultyTrainSeed, "deterministic training PRNG seed")
		epochs    = flag.Int("epochs", difficultytrain.DefaultDifficultyTrainEpochs, "training epochs")
		verify    = flag.Bool("verify", false, "verify -out bytes match deterministic training without writing")
	)
	flag.Parse()

	var samples []difficultytrain.DifficultySample
	if *bootstrap {
		samples = append(samples, difficultytrain.DefaultDifficultyBootstrapSamples()...)
	}
	if *jsonPath != "" {
		extra, err := difficultytrain.LoadDifficultySamplesFromJSON(*jsonPath)
		if err != nil {
			log.Fatalf("train-difficulty: load json %q: %v", *jsonPath, err)
		}
		samples = append(samples, extra...)
	}
	if *dbPath != "" {
		extra, err := difficultytrain.LoadDifficultySamplesFromSQLite(*dbPath)
		if err != nil {
			log.Fatalf("train-difficulty: load sqlite %q: %v", *dbPath, err)
		}
		samples = append(samples, extra...)
	}
	if len(samples) == 0 {
		log.Fatal("train-difficulty: 0 samples loaded (enable -bootstrap or pass -json/-db)")
	}

	raw, rep, err := difficultytrain.TrainDifficultyModel(samples, difficultytrain.DifficultyTrainConfig{
		Seed:   *seed,
		Epochs: *epochs,
	})
	if err != nil {
		log.Fatalf("train-difficulty: train failed: %v", err)
	}

	if *verify {
		cur, readErr := os.ReadFile(*outPath)
		if readErr != nil {
			log.Fatalf("train-difficulty: read %q for verification: %v", *outPath, readErr)
		}
		if !bytes.Equal(cur, raw) {
			log.Fatalf("train-difficulty: drift detected in %s (want sha256=%s)", *outPath, rep.ModelSHA256)
		}
	} else {
		if mkErr := os.MkdirAll(filepath.Dir(*outPath), 0o755); mkErr != nil {
			log.Fatalf("train-difficulty: mkdir %q: %v", filepath.Dir(*outPath), mkErr)
		}
		if wErr := os.WriteFile(*outPath, raw, 0o644); wErr != nil {
			log.Fatalf("train-difficulty: write %q: %v", *outPath, wErr)
		}
	}

	enc, _ := json.MarshalIndent(rep, "", "  ")
	fmt.Println(string(enc))
}
