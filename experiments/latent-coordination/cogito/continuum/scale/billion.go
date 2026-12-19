package main

import (
	"compress/gzip"
	"encoding/binary"
	"fmt"
	"os"
	"strings"
)

// Compare full encoded inputs against training, including possible collisions
// after words outside the dictionary are mapped to the common unknown ID.
func billionInputs(dir string) {
	var v vocab
	read(dir+"/vocab.json", &v)
	var meta struct {
		VocabSHA string `json:"vocab_sha256"`
		TrainSHA string `json:"train_sha256"`
	}
	read(dir+"/data.json", &meta)
	if digest(dir+"/vocab.json") != meta.VocabSHA || digest(dir+"/train.gz") != meta.TrainSHA {
		panic("vocabulary or data changed")
	}
	f, err := os.Open(dir + "/train.gz")
	must(err)
	defer f.Close()
	z, err := gzip.NewReader(f)
	must(err)
	defer z.Close()
	seen := make(map[[maxWords]uint16]bool, trainN)
	for range trainN {
		var row [maxWords*2 + 1]uint16
		must(binary.Read(z, binary.LittleEndian, &row))
		seen[[maxWords]uint16(row[:maxWords])] = true
	}
	var inputs [][]int
	clean := map[string]bool{}
	for _, path := range []string{"heldout.jsonl", "asr.jsonl", "kokoro.jsonl", "billion/fresh.jsonl"} {
		matches := 0
		rows := probes(path)
		for _, p := range rows {
			words := tokens(p.Text)
			if len(words) == 0 || len(words) > maxWords {
				panic("invalid evaluation length")
			}
			key := strings.Join(words, " ")
			if path == "heldout.jsonl" || path == "billion/fresh.jsonl" {
				if clean[key] {
					panic("duplicate clean prompt " + key)
				}
				clean[key] = true
			}
			ids := v.ids(words)
			var encoded [maxWords]uint16
			for j, id := range ids {
				encoded[j] = uint16(id)
			}
			if seen[encoded] {
				matches++
			}
			inputs = append(inputs, ids)
		}
		if matches != 0 {
			panic(fmt.Sprintf("%s overlaps with training on %d encoded inputs", path, matches))
		}
		fmt.Println(path, len(rows), "probes,", matches, "encoded training matches")
	}
	if len(inputs) != 504 {
		panic("unexpected panel length")
	}
	save(dir+"/inputs.json", inputs)
}
