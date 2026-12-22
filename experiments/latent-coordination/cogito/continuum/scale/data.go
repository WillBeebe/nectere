package main

import (
	"bufio"
	"compress/gzip"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/scale/corpus"
)

const maxWords = 32
const trainN = 131072

var operations = strings.Fields("unknown locate has give plan relation where who what why history forget undo confirm deny")
var wordRE = regexp.MustCompile("[a-z0-9]+(?:'[a-z]+)?")

func tokens(s string) []string {
	words := wordRE.FindAllString(strings.ReplaceAll(strings.ToLower(s), "’", "'"), -1)
	var out []string
	for _, w := range words {
		switch {
		case strings.HasSuffix(w, "'ll"):
			out = append(out, strings.TrimSuffix(w, "'ll"), "will")
		case strings.HasSuffix(w, "'re"):
			out = append(out, strings.TrimSuffix(w, "'re"), "are")
		case w == "i'm":
			out = append(out, "i", "am")
		case strings.HasSuffix(w, "'s"):
			base := strings.TrimSuffix(w, "'s")
			suffix := "'s"
			switch base {
			case "where", "who", "what", "that", "it", "there", "he", "she", "here":
				suffix = "is"
			}
			out = append(out, base, suffix)
		default:
			out = append(out, w)
		}
	}
	return out
}

type probe struct {
	corpus.Example
	Group    string `json:"group"`
	Original string `json:"original,omitempty"`
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}
func probes(path string) []probe {
	f, err := os.Open(path)
	must(err)
	defer f.Close()
	var out []probe
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var p probe
		must(json.Unmarshal(sc.Bytes(), &p))
		if !slices.Contains(operations, p.Op) || p.Group == "" {
			panic("invalid probe")
		}
		out = append(out, p)
	}
	must(sc.Err())
	return out
}

// Align longer spans first, preferring the last mention after a correction.
func tagsFor(words []string, e corpus.Example) ([]int, bool) {
	tags := make([]int, len(words))
	slots := [][]string{tokens(e.Subject), tokens(e.Object), tokens(e.Extra), tokens(e.Time)}
	order := []int{0, 1, 2, 3}
	slices.SortStableFunc(order, func(a, b int) int { return len(slots[b]) - len(slots[a]) })
	for _, k := range order {
		span := slots[k]
		if len(span) == 0 {
			continue
		}
		found := false
		for i := len(words) - len(span); i >= 0; i-- {
			end := i + len(span)
			if slices.Equal(words[i:end], span) && !slices.ContainsFunc(tags[i:end], func(t int) bool { return t != 0 }) {
				for j := i; j < end; j++ {
					tags[j] = k + 1
				}
				found = true
				break
			}
		}
		if !found {
			return nil, false
		}
	}
	return tags, true
}

type vocab map[string]int

func (v vocab) ids(ws []string) []int {
	ids := make([]int, len(ws))
	for i, w := range ws {
		ids[i] = max(1, v[w])
	}
	return ids
}

func save(path string, data any) {
	b, err := json.MarshalIndent(data, "", "  ")
	must(err)
	must(os.WriteFile(path, append(b, '\n'), 0644))
}
func digest(path string) string {
	f, err := os.Open(path)
	must(err)
	defer f.Close()
	sum := sha256.New()
	_, err = io.Copy(sum, f)
	must(err)
	return fmt.Sprintf("%x", sum.Sum(nil))
}

func prepare(dir string) {
	excluded := map[string]bool{}
	for _, p := range probes("heldout.jsonl") {
		excluded[strings.Join(tokens(p.Text), " ")] = true
	}
	type item struct {
		w    []string
		tags []int
		op   int
	}
	var items []item
	count := map[string]int{}
	hist := map[string]int{}
	// Fit a word dictionary on the training stream only. Keep every rare name
	// copyable via the same unknown embedding as novel words at inference.
	dropped, overlap := 0, 0
	for _, e := range corpus.Generate(8342, trainN+16000) {
		ws := tokens(e.Text)
		if excluded[strings.Join(ws, " ")] {
			overlap++
			continue
		}
		tags, ok := tagsFor(ws, e)
		if !ok || len(ws) > maxWords || len(ws) == 0 {
			dropped++
			continue
		}
		for _, w := range ws {
			count[w]++
		}
		op := slices.Index(operations, e.Op)
		if op < 0 {
			panic(e.Op)
		}
		items = append(items, item{ws, tags, op})
		hist[e.Op]++
		if len(items) == trainN {
			break
		}
	}
	if len(items) != trainN {
		panic("insufficient rows")
	}
	keys := []string{}
	for w, n := range count {
		if n >= 5 {
			keys = append(keys, w)
		}
	}
	slices.Sort(keys)
	v := vocab{}
	for i, w := range keys {
		v[w] = i + 2
	}
	save(dir+"/vocab.json", v)
	path := dir + "/train.gz"
	f, err := os.Create(path)
	must(err)
	z := gzip.NewWriter(f)
	for _, row := range items {
		var b [2*maxWords + 1]uint16
		for i, id := range v.ids(row.w) {
			b[i] = uint16(id)
			b[maxWords+i] = uint16(row.tags[i])
		}
		b[2*maxWords] = uint16(row.op)
		must(binary.Write(z, binary.LittleEndian, b))
	}
	must(z.Close())
	must(f.Close())
	save(dir+"/data.json", map[string]any{"seed": 8342, "size": len(items), "skipped": dropped, "panel_matches_excluded": overlap, "vocab": len(v) + 2, "operations": operations, "histogram": hist, "train_sha256": digest(path), "vocab_sha256": digest(dir + "/vocab.json"), "panel_sha256": digest("heldout.jsonl")})
	fmt.Println("Prepared", len(items), "examples,", len(v)+2, "token IDs,", dropped, "skipped,", overlap, "panel matches excluded")
}
