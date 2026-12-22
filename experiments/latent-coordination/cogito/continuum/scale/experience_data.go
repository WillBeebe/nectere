package main

import (
	"compress/gzip"
	"encoding/binary"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/scale/corpus"
)

const experienceSeed = 81431

var curricula = []string{"control", "rich", "expanded"}
var fits = []string{"9131", "9132"}
var cleanPanels = []string{"experience/heldout.jsonl", "heldout.jsonl", "billion/fresh.jsonl"}

type trainingRow struct {
	w     []string
	roles []int
	op    int
}
type wordIDs [maxWords]uint16

func encodeWords(v vocab, ws []string) (b wordIDs) {
	for i, w := range ws {
		b[i] = uint16(max(v[w], 1))
	}
	return
}

func packExamples(dir string, v vocab, rows []trainingRow, removed int) {
	must(os.MkdirAll(dir, 0755))
	save(dir+"/vocab.json", v)
	f, err := os.Create(dir + "/train.gz")
	must(err)
	gz := gzip.NewWriter(f)
	hist := map[string]int{}
	unique := map[string]bool{}
	unknown, total := 0, 0
	for _, row := range rows {
		var b [maxWords*2 + 1]uint16
		ids := encodeWords(v, row.w)
		copy(b[:], ids[:])
		for i, r := range row.roles {
			b[maxWords+i] = uint16(r)
			total++
			if ids[i] == 1 {
				unknown++
			}
		}
		b[2*maxWords] = uint16(row.op)
		hist[operations[row.op]]++
		unique[strings.Join(row.w, " ")] = true
		must(binary.Write(gz, binary.LittleEndian, b))
	}
	must(gz.Close())
	must(f.Close())
	save(dir+"/data.json", map[string]any{"seed": experienceSeed, "operations": operations, "vocab": len(v) + 2, "size": len(rows), "distinct_texts": len(unique), "unknown_tokens": unknown, "tokens": total, "histogram": hist, "excluded": removed, "vocab_sha256": digest(dir + "/vocab.json"), "train_sha256": digest(dir + "/train.gz")})
	fmt.Println(dir, len(rows), "rows,", len(unique), "distinct,", removed, "removed,", len(v)+2, "token IDs")
}

// Reject exact and unknown-collapsed evaluation inputs using the narrower
// original dictionary. Extending this dictionary can only split collisions.
func prepareExperience(dir string) {
	var base vocab
	read(dir+"/vocab.json", &base)
	var ref struct {
		Data struct {
			VocabSHA string `json:"vocab_sha256"`
		}
	}
	read("results.json", &ref)
	if digest(dir+"/vocab.json") != ref.Data.VocabSHA {
		panic("prior dictionary is not pinned")
	}
	reserved := map[wordIDs]bool{}
	for _, file := range cleanPanels {
		for _, row := range probes(file) {
			reserved[encodeWords(base, tokens(row.Text))] = true
		}
	}
	for i, generate := range []func(int64, int) []corpus.Example{corpus.Generate, corpus.Rich} {
		var rows []trainingRow
		count := map[string]int{}
		skipped := 0
		for _, e := range generate(experienceSeed, trainN+32000) {
			ws := tokens(e.Text)
			if len(ws) == 0 || len(ws) > maxWords || reserved[encodeWords(base, ws)] {
				skipped++
				continue
			}
			labels, ok := tagsFor(ws, e)
			op := slices.Index(operations, e.Op)
			if !ok || op < 0 {
				panic(fmt.Sprintf("bad training frame %+v", e))
			}
			for _, w := range ws {
				count[w]++
			}
			rows = append(rows, trainingRow{ws, labels, op})
			if len(rows) == trainN {
				break
			}
		}
		if len(rows) != trainN {
			panic("too few examples")
		}
		packExamples(filepath.Join(dir, "experience", curricula[i]), base, rows, skipped)
		if i == 1 {
			extended := maps.Clone(base)
			for _, w := range slices.Sorted(maps.Keys(count)) {
				if count[w] >= 5 && extended[w] == 0 {
					extended[w] = len(extended) + 2
				}
			}
			packExamples(filepath.Join(dir, "experience", "expanded"), extended, rows, skipped)
		}
	}
}
