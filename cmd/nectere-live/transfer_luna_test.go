package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"
)

type joinReaderScore struct {
	Reader, Memory                  string
	Correct, Cited, Failures, Total int
}

var joinModes = []string{"qwen", "luna", "oracle"}

func lunaRecallInput(question string, entries []memoryEntry) (string, string, error) {
	packet, err := memoryPacket(question, entries)
	if err != nil {
		return "", "", err
	}
	prompt := recallInstructions + "\nReturn only the requested JSON. Do not run tools or read files.\n" + packet
	schema, err := json.Marshal(memoryFormat())
	if err != nil {
		return "", "", err
	}
	hash := fmt.Sprintf("%x", sha256.Sum256(append([]byte(prompt), schema...)))
	return prompt, hash, nil
}
func scoreJoins(histories []transferHistory, qwen, luna []recallReceipt) ([]joinReaderScore, error) {
	var scores []joinReaderScore
	for i, rows := range [][]recallReceipt{qwen, luna} {
		reader := []string{"qwen", "luna"}[i]
		for _, mode := range joinModes {
			s := joinReaderScore{Reader: reader, Memory: mode}
			seen := map[[2]int]bool{}
			for _, r := range rows {
				if r.Memory != mode {
					continue
				}
				if r.History < 1 || r.History > len(histories) || r.Probe < 1 || r.Probe > len(histories[r.History-1].Probes) {
					return nil, fmt.Errorf("invalid join receipt")
				}
				p := histories[r.History-1].Probes[r.Probe-1]
				if p.Kind != "join" {
					continue
				}
				key := [2]int{r.History, r.Probe}
				if seen[key] {
					return nil, fmt.Errorf("duplicate join receipt")
				}
				seen[key] = true
				s.Total++
				if r.Problem != "" {
					s.Failures++
				}
				if correct(p, r) {
					s.Correct++
				}
				if cites(p, r) {
					s.Cited++
				}
			}
			if s.Total != 15 {
				return nil, fmt.Errorf("incomplete %s/%s joins", reader, mode)
			}
			scores = append(scores, s)
		}
	}
	return scores, nil
}

// A secondary matched comparison on the pre-existing join questions only.
// Each Luna call is independent, with an identical memory snapshot and no images.
func TestLunaRecallTransfer(t *testing.T) {
	root := os.Getenv("NECTERE_TRANSFER_LUNA")
	if root == "" {
		t.Skip("set NECTERE_TRANSFER_LUNA for the matched Luna reader")
	}
	if _, err := os.Stat(filepath.Join(root, "luna-join-recall.json")); !os.IsNotExist(err) {
		t.Fatal("Luna receipt file already exists")
	}
	frozen, err := os.ReadFile(filepath.Join(root, "memories.json"))
	if err != nil {
		t.Fatal(err)
	}
	var histories []transferHistory
	var snapshots []memorySnapshot
	if err := readStudy(root, "fixture.json", &histories); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(frozen, &snapshots); err != nil {
		t.Fatal(err)
	}
	type job struct {
		Receipt recallReceipt
		Prompt  string
	}
	var jobs []job
	for _, h := range histories {
		for i, p := range h.Probes {
			if p.Kind != "join" {
				continue
			}
			for _, m := range joinModes {
				at := slices.IndexFunc(snapshots, func(s memorySnapshot) bool { return s.History == h.ID && s.Writer == m })
				if at < 0 {
					t.Fatal("missing memory snapshot")
				}
				prompt, hash, err := lunaRecallInput(p.Question, snapshots[at].Entries)
				if err != nil {
					t.Fatal(err)
				}
				jobs = append(jobs, job{Receipt: recallReceipt{History: h.ID, Probe: i + 1, Memory: m, RequestSHA256: hash}, Prompt: prompt})
			}
		}
	}
	receipts := make([]recallReceipt, len(jobs))
	queue := make(chan int, len(jobs))
	for i := range jobs {
		queue <- i
	}
	close(queue)
	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			for i := range queue {
				item := jobs[i]
				start := time.Now()
				ctx, cancel := context.WithTimeout(t.Context(), 55*time.Second)
				raw, err := lunaStructured(ctx, item.Prompt, memoryFormat(), nil)
				cancel()
				if err == nil {
					err = json.Unmarshal([]byte(raw), &item.Receipt.Response)
				}
				if err != nil {
					item.Receipt.Problem = err.Error()
				}
				item.Receipt.ElapsedMS = time.Since(start).Milliseconds()
				receipts[i] = item.Receipt
				t.Logf("Luna join receipt %d/%d", i+1, len(jobs))
			}
		})
	}
	wg.Wait()
	if err := writeStudy(root, "luna-join-recall.json", receipts); err != nil {
		t.Fatal(err)
	}
	if current, err := os.ReadFile(filepath.Join(root, "memories.json")); err != nil || !bytes.Equal(current, frozen) {
		t.Fatal("frozen memories changed")
	}
	var qwen []recallReceipt
	if err := readStudy(root, "recall.json", &qwen); err != nil {
		t.Fatal(err)
	}
	scores, err := scoreJoins(histories, qwen, receipts)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeStudy(root, "luna-join-results.json", scores); err != nil {
		t.Fatal(err)
	}
	t.Logf("join results: %+v", scores)
}

func TestLunaJoinReplay(t *testing.T) {
	root := os.Getenv("NECTERE_TRANSFER_REPLAY")
	if root == "" {
		t.Skip("set NECTERE_TRANSFER_REPLAY")
	}
	var histories []transferHistory
	var snapshots []memorySnapshot
	var qwen, luna []recallReceipt
	var want []joinReaderScore
	for _, f := range []struct {
		name string
		dst  any
	}{{"fixture.json", &histories}, {"memories.json", &snapshots}, {"recall.json", &qwen}, {"luna-join-recall.json", &luna}, {"luna-join-results.json", &want}} {
		if err := readStudy(root, f.name, f.dst); err != nil {
			t.Fatal(err)
		}
	}
	for _, r := range luna {
		at := slices.IndexFunc(snapshots, func(s memorySnapshot) bool { return s.History == r.History && s.Writer == r.Memory })
		if at < 0 {
			t.Fatal("missing memory")
		}
		_, hash, err := lunaRecallInput(histories[r.History-1].Probes[r.Probe-1].Question, snapshots[at].Entries)
		if err != nil || hash != r.RequestSHA256 {
			t.Fatal("Luna request hash changed")
		}
	}
	got, err := scoreJoins(histories, qwen, luna)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, want) {
		t.Fatal("Luna join grades changed")
	}
}
