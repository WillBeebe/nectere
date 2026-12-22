package main

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/memoria/scene"
)

const horizontalPrompt = "Which object changes position across the three images? Describe that object's color and horizontal position (left, center, or right) in the final image. In the focus record, position must describe the horizontal axis only."

func TestHorizontalTransfer(t *testing.T) {
	parent := os.Getenv("NECTERE_TRANSFER_HORIZONTAL")
	if parent == "" {
		t.Skip("set NECTERE_TRANSFER_HORIZONTAL to clarify the moving observations")
	}
	root := filepath.Join(parent, "horizontal")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	var histories []transferHistory
	var writes []enrollment
	var original []recallReceipt
	for _, f := range []struct {
		name string
		dst  any
	}{{"fixture.json", &histories}, {"enrollment.json", &writes}, {"recall.json", &original}} {
		if err := readStudy(parent, f.name, f.dst); err != nil {
			t.Fatal(err)
		}
	}
	for i := range histories {
		for j := range histories[i].Views {
			v := &histories[i].Views[j]
			for k, path := range v.Frames {
				v.Frames[k] = "../" + path
			}
			if v.Truth.Action == "moving" {
				v.Prompt = horizontalPrompt
			}
		}
	}
	if err := writeStudy(root, "fixture.json", histories); err != nil {
		t.Fatal(err)
	}
	for _, h := range histories {
		for _, v := range h.Views {
			if v.Truth.Action != "moving" {
				continue
			}
			var images [][]byte
			for i, path := range v.Frames {
				b, err := os.ReadFile(filepath.Join(root, path))
				if err != nil || fmt.Sprintf("%x", sha256.Sum256(b)) != v.Hashes[i] {
					t.Fatal("changed frame")
				}
				images = append(images, b)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 55*time.Second)
			var c conversation
			a := c.respondComparison(ctx, v.Prompt, question{Still: images[0], Video: images[1:]}, visionURL, lunaVision)
			cancel()
			for _, r := range a.Models {
				mode := strings.ToLower(r.Model)
				at := slices.IndexFunc(writes, func(e enrollment) bool { return e.History == h.ID && e.Turn == v.Turn && e.Model == mode })
				if at < 0 {
					t.Fatal("missing original enrollment")
				}
				e := enrollment{History: h.ID, Turn: v.Turn, Model: mode, Response: r.Response, Problem: r.Problem, ElapsedMS: r.ElapsedMS}
				if r.Focus != nil {
					e.Estimate = *r.Focus
				}
				writes[at] = e
			}
			t.Logf("clarified history %d observation %d collected", h.ID, v.Turn)
		}
	}
	if err := writeStudy(root, "enrollment.json", writes); err != nil {
		t.Fatal(err)
	}
	var snapshots []memorySnapshot
	for _, h := range histories {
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
			snapshots = append(snapshots, buildSnapshot(h.ID, mode, values))
		}
	}
	if err := writeStudy(root, "memories.json", snapshots); err != nil {
		t.Fatal(err)
	}
	frozen, err := os.ReadFile(filepath.Join(root, "memories.json"))
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("sealed clarified memories %x", sha256.Sum256(frozen))
	snapshots = nil
	if err := readStudy(root, "memories.json", &snapshots); err != nil {
		t.Fatal(err)
	}
	var receipts []recallReceipt
	for _, r := range original {
		if r.Memory == "oracle" || r.Memory == "empty" {
			receipts = append(receipts, r)
		}
	}
	for _, h := range histories {
		for i, p := range h.Probes {
			for j := range 2 {
				mode := memoryModes[(h.ID+i+j)%2]
				at := slices.IndexFunc(snapshots, func(s memorySnapshot) bool { return s.History == h.ID && s.Writer == mode })
				if at < 0 {
					t.Fatal("missing clarified memory")
				}
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				start := time.Now()
				reply, hash, err := askMemory(ctx, p.Question, snapshots[at].Entries)
				cancel()
				r := recallReceipt{History: h.ID, Probe: i + 1, Memory: mode, Response: reply, RequestSHA256: hash, ElapsedMS: time.Since(start).Milliseconds()}
				if err != nil {
					r.Problem = err.Error()
				}
				receipts = append(receipts, r)
			}
		}
		t.Logf("clarified history %d read", h.ID)
		if err := writeStudy(root, "recall.json", receipts); err != nil {
			t.Fatal(err)
		}
	}
	results, err := scoreTransfer(histories, writes, receipts)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeStudy(root, "results.json", results); err != nil {
		t.Fatal(err)
	}
	t.Logf("clarified results: %+v", results)
}
