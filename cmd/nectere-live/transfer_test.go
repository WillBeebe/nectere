package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/memoria/scene"
)

type enrollment struct {
	History, Turn            int
	Model, Response, Problem string
	Estimate                 scene.Estimate
	ElapsedMS                int64
}
type memoryEntry struct {
	Observation int
	scene.Estimate
}
type memorySnapshot struct {
	History int
	Writer  string
	Entries []memoryEntry
}
type memoryReply struct {
	Answer  string
	Sources []int
}
type recallReceipt struct {
	History, Probe int
	Memory         string
	Response       memoryReply
	Problem        string
	ElapsedMS      int64
	RequestSHA256  string
}
type writerScore struct {
	Model                                                 string
	Object, Color, Position, Action, All, Views, Failures int
}
type readerScore struct {
	Memory                                                        string
	Correct, Cited, Direct, Lookup, Join, Absent, Failures, Total int
}
type transferResults struct {
	Writers []writerScore
	Readers []readerScore
	Paired  struct{ LunaOnly, QwenOnly, Both, Neither int }
}

const recallInstructions = "You are a fresh reader of a visual memory. The numbered records are the only evidence. Each record describes the focus object of one past observation, in chronological order. An omitted attribute is unknown. Answer the question with just one exact object, color, position, action, yes, no, or unknown. Use unknown if the requested fact cannot be established. List the observation numbers needed to support the answer. For a question linking two observations cite both. For unknown use an empty list. Never guess or use facts from outside the supplied records."

func writeStudy(root, name string, data any) error {
	raw, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(root, name), append(raw, '\n'), 0600)
}
func readStudy(root, name string, data any) error {
	raw, err := os.ReadFile(filepath.Join(root, name))
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, data)
}

func buildSnapshot(history int, writer string, estimates []scene.Estimate) memorySnapshot {
	var memory scene.Session
	for _, v := range estimates {
		memory.Remember(v)
	}
	s := memorySnapshot{History: history, Writer: writer, Entries: make([]memoryEntry, 0, len(estimates))}
	for i := range estimates {
		v, _ := memory.Recall(len(estimates) - i - 1)
		s.Entries = append(s.Entries, memoryEntry{Observation: i + 1, Estimate: v})
	}
	return s
}

func memoryPacket(question string, entries []memoryEntry) (string, error) {
	if entries == nil {
		entries = []memoryEntry{}
	}
	packet, err := json.Marshal(struct {
		Question     string
		Observations []memoryEntry
	}{question, entries})
	return string(packet), err
}
func memoryFormat() obj {
	return obj{"type": "object", "properties": obj{
		"answer":  obj{"type": "string"},
		"sources": obj{"type": "array", "items": obj{"type": "integer", "minimum": 1, "maximum": transferViews}, "maxItems": 2},
	}, "required": []string{"answer", "sources"}, "additionalProperties": false}
}
func recallBody(question string, entries []memoryEntry) ([]byte, error) {
	packet, err := memoryPacket(question, entries)
	if err != nil {
		return nil, err
	}
	return json.Marshal(obj{"model": visionModel, "format": memoryFormat(), "messages": []message{{Role: "system", Content: recallInstructions}, {Role: "user", Content: packet}}, "stream": false, "keep_alive": "180s", "options": obj{"num_ctx": 8192, "num_predict": 256, "temperature": 0, "seed": 17}})
}

func askMemory(ctx context.Context, question string, entries []memoryEntry) (memoryReply, string, error) {
	var out memoryReply
	body, err := recallBody(question, entries)
	if err != nil {
		return out, "", err
	}
	hash := fmt.Sprintf("%x", sha256.Sum256(body))
	req, err := http.NewRequestWithContext(ctx, "POST", visionURL, bytes.NewReader(body))
	if err != nil {
		return out, hash, err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := local.Do(req)
	if err != nil {
		return out, hash, err
	}
	defer res.Body.Close()
	var reply struct {
		Done    bool
		Reason  string `json:"done_reason"`
		Message message
	}
	if res.StatusCode != http.StatusOK || json.NewDecoder(io.LimitReader(res.Body, 65536)).Decode(&reply) != nil || !reply.Done || reply.Reason == "length" || reply.Message.Role != "assistant" {
		return out, hash, fmt.Errorf("incomplete Qwen memory reply (HTTP %d)", res.StatusCode)
	}
	if err := json.Unmarshal([]byte(reply.Message.Content), &out); err != nil {
		return out, hash, err
	}
	return out, hash, nil
}

func cleanAnswer(s string) string { return strings.Trim(strings.ToLower(strings.TrimSpace(s)), ". !") }
func correct(p transferProbe, r recallReceipt) bool {
	return r.Problem == "" && cleanAnswer(r.Response.Answer) == p.Expected
}
func cites(p transferProbe, r recallReceipt) bool {
	if !correct(p, r) || len(r.Response.Sources) != len(p.Sources) {
		return false
	}
	for _, n := range p.Sources {
		if !slices.Contains(r.Response.Sources, n) {
			return false
		}
	}
	return true
}

var memoryModes = []string{"qwen", "luna", "oracle", "empty"}

func scoreTransfer(histories []transferHistory, writes []enrollment, reads []recallReceipt) (transferResults, error) {
	var results transferResults
	for _, model := range []string{"qwen", "luna"} {
		score := writerScore{Model: model}
		seen := map[[2]int]bool{}
		for _, r := range writes {
			if r.Model != model {
				continue
			}
			index := [2]int{r.History, r.Turn}
			if r.History < 1 || r.History > len(histories) || r.Turn < 1 || r.Turn > transferViews || seen[index] {
				return results, fmt.Errorf("invalid enrollment %v", index)
			}
			seen[index] = true
			score.Views++
			if r.Problem != "" {
				score.Failures++
				continue
			}
			want := histories[r.History-1].Views[r.Turn-1].Truth
			got := r.Estimate
			if want.Object == got.Object {
				score.Object++
			}
			if want.Color == got.Color {
				score.Color++
			}
			if want.Position == got.Position {
				score.Position++
			}
			if want.Action == got.Action {
				score.Action++
			}
			if want == got {
				score.All++
			}
		}
		if score.Views != len(histories)*transferViews {
			return results, fmt.Errorf("missing %s enrollment", model)
		}
		results.Writers = append(results.Writers, score)
	}
	paired := map[[2]int][2]bool{}
	for modeIndex, mode := range memoryModes {
		score := readerScore{Memory: mode}
		seen := map[[2]int]bool{}
		for _, r := range reads {
			if r.Memory != mode {
				continue
			}
			index := [2]int{r.History, r.Probe}
			if r.History < 1 || r.History > len(histories) || r.Probe < 1 || r.Probe > len(histories[r.History-1].Probes) || seen[index] {
				return results, fmt.Errorf("invalid recall receipt %v", index)
			}
			seen[index] = true
			p := histories[r.History-1].Probes[r.Probe-1]
			score.Total++
			if modeIndex < 2 {
				pair := paired[index]
				pair[modeIndex] = correct(p, r)
				paired[index] = pair
			}
			if r.Problem != "" {
				score.Failures++
				continue
			}
			if !correct(p, r) {
				continue
			}
			score.Correct++
			if cites(p, r) {
				score.Cited++
			}
			switch p.Kind {
			case "direct":
				score.Direct++
			case "lookup":
				score.Lookup++
			case "join":
				score.Join++
			case "absent":
				score.Absent++
			}
		}
		if score.Total != len(histories)*10 {
			return results, fmt.Errorf("missing %s probes", mode)
		}
		results.Readers = append(results.Readers, score)
	}
	for _, p := range paired {
		switch {
		case p[0] && p[1]:
			results.Paired.Both++
		case p[0]:
			results.Paired.QwenOnly++
		case p[1]:
			results.Paired.LunaOnly++
		default:
			results.Paired.Neither++
		}
	}
	return results, nil
}

// A new output directory creates all truth keys and frames before the first
// model call. Every provider invocation receives only prompt and images,
// or one probe and one frozen estimate list. No grading during collection.
func TestVisualMemoryTransfer(t *testing.T) {
	root := os.Getenv("NECTERE_TRANSFER_OUT")
	if root == "" {
		t.Skip("set NECTERE_TRANSFER_OUT to collect a new visual study")
	}
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	histories, err := generateTransfer(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeStudy(root, "fixture.json", histories); err != nil {
		t.Fatal(err)
	}
	fixtureBytes, err := os.ReadFile(filepath.Join(root, "fixture.json"))
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("sealed fixture %x", sha256.Sum256(fixtureBytes))
	var writes []enrollment
	var snapshots []memorySnapshot
	for _, h := range histories {
		var c conversation
		var estimates [2][]scene.Estimate
		for _, view := range h.Views {
			var images [][]byte
			for n, path := range view.Frames {
				data, err := os.ReadFile(filepath.Join(root, path))
				if err != nil {
					t.Fatal(err)
				}
				if fmt.Sprintf("%x", sha256.Sum256(data)) != view.Hashes[n] {
					t.Fatal("changed frame")
				}
				images = append(images, data)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 55*time.Second)
			a := c.respondComparison(ctx, view.Prompt, question{Still: images[0], Video: images[1:]}, visionURL, lunaVision)
			cancel()
			for i, r := range a.Models {
				record := enrollment{History: h.ID, Turn: view.Turn, Model: strings.ToLower(r.Model), Response: r.Response, Problem: r.Problem, ElapsedMS: r.ElapsedMS}
				if r.Focus != nil {
					record.Estimate = *r.Focus
				}
				estimates[i] = append(estimates[i], record.Estimate)
				writes = append(writes, record)
			}
			t.Logf("history %d observation %d collected", h.ID, view.Turn)
			if err := writeStudy(root, "enrollment.json", writes); err != nil {
				t.Fatal(err)
			}
		}
		for i, m := range memoryModes[:2] {
			snapshots = append(snapshots, buildSnapshot(h.ID, m, estimates[i]))
		}
		var truth []scene.Estimate
		for _, v := range h.Views {
			truth = append(truth, v.Truth)
		}
		snapshots = append(snapshots, buildSnapshot(h.ID, "oracle", truth), memorySnapshot{History: h.ID, Writer: "empty", Entries: []memoryEntry{}})
	}
	if err := writeStudy(root, "memories.json", snapshots); err != nil {
		t.Fatal(err)
	}
	// Reopen the transferred memories from disk. No writer conversation state
	// or prior model response can enter this new reader.
	frozen, err := os.ReadFile(filepath.Join(root, "memories.json"))
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("sealed memories %x", sha256.Sum256(frozen))
	snapshots = nil
	if err := json.Unmarshal(frozen, &snapshots); err != nil {
		t.Fatal(err)
	}
	var receipts []recallReceipt
	for _, h := range histories {
		for i, p := range h.Probes {
			// Rotate the arm order to avoid a systematic warm-cache advantage.
			for j := range memoryModes {
				mode := memoryModes[(h.ID+i+j)%len(memoryModes)]
				pos := slices.IndexFunc(snapshots, func(s memorySnapshot) bool { return s.History == h.ID && s.Writer == mode })
				if pos < 0 {
					t.Fatal("missing memory")
				}
				start := time.Now()
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				reply, hash, err := askMemory(ctx, p.Question, snapshots[pos].Entries)
				cancel()
				r := recallReceipt{History: h.ID, Probe: i + 1, Memory: mode, Response: reply, ElapsedMS: time.Since(start).Milliseconds(), RequestSHA256: hash}
				if err != nil {
					r.Problem = err.Error()
				}
				receipts = append(receipts, r)
			}
			if err := writeStudy(root, "recall.json", receipts); err != nil {
				t.Fatal(err)
			}
		}
		t.Logf("history %d all read-only probes collected", h.ID)
	}
	if current, err := os.ReadFile(filepath.Join(root, "memories.json")); err != nil || !bytes.Equal(current, frozen) {
		t.Fatal("frozen memory changed during evaluation")
	}
	results, err := scoreTransfer(histories, writes, receipts)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeStudy(root, "results.json", results); err != nil {
		t.Fatal(err)
	}
	t.Logf("results: %+v", results)
}

func TestTransferReplay(t *testing.T) {
	root := os.Getenv("NECTERE_TRANSFER_REPLAY")
	if root == "" {
		t.Skip("set NECTERE_TRANSFER_REPLAY to replay a completed visual study")
	}
	var histories []transferHistory
	var writes []enrollment
	var snapshots []memorySnapshot
	var receipts []recallReceipt
	var graded transferResults
	for _, file := range []struct {
		name string
		dst  any
	}{{"fixture.json", &histories}, {"enrollment.json", &writes}, {"memories.json", &snapshots}, {"recall.json", &receipts}, {"results.json", &graded}} {
		if err := readStudy(root, file.name, file.dst); err != nil {
			t.Fatal(err)
		}
	}
	// Verify source frames and reconstruct the exact Memoria payloads from
	// observed estimates, not from the evaluator's answer keys.
	for _, h := range histories {
		for _, v := range h.Views {
			for i, path := range v.Frames {
				data, err := os.ReadFile(filepath.Join(root, path))
				if err != nil || fmt.Sprintf("%x", sha256.Sum256(data)) != v.Hashes[i] {
					t.Fatal("frame hash mismatch")
				}
			}
		}
		for _, mode := range memoryModes {
			var values []scene.Estimate
			switch mode {
			case "oracle":
				for _, v := range h.Views {
					values = append(values, v.Truth)
				}
			case "qwen", "luna":
				for _, r := range writes {
					if r.History == h.ID && r.Model == mode {
						values = append(values, r.Estimate)
					}
				}
			}
			want := buildSnapshot(h.ID, mode, values)
			at := slices.IndexFunc(snapshots, func(s memorySnapshot) bool { return s.History == h.ID && s.Writer == mode })
			if at < 0 || !slices.Equal(snapshots[at].Entries, want.Entries) {
				t.Fatal("memory reconstruction mismatch")
			}
		}
	}
	for _, r := range receipts {
		at := slices.IndexFunc(snapshots, func(s memorySnapshot) bool { return s.History == r.History && s.Writer == r.Memory })
		if at < 0 {
			t.Fatal("missing memory")
		}
		body, err := recallBody(histories[r.History-1].Probes[r.Probe-1].Question, snapshots[at].Entries)
		if err != nil || fmt.Sprintf("%x", sha256.Sum256(body)) != r.RequestSHA256 {
			t.Fatal("request changed")
		}
	}
	replayed, err := scoreTransfer(histories, writes, receipts)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := json.Marshal(replayed)
	want, _ := json.Marshal(graded)
	if !bytes.Equal(got, want) {
		t.Fatal("grade changed")
	}
	t.Logf("verified %d enrollments and %d isolated Qwen recall calls", len(writes), len(receipts))
}
