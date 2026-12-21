package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/voicegraph/timingapi"
)

func TestFari5TimingClient(t *testing.T) {
	const caption = `{"kind":"caption","text":"together","revision":1}` + "\n"
	for _, tc := range []struct {
		name      string
		input     string
		wantKinds []string
		wantErr   bool
	}{
		{"finish", caption + `{"kind":"finish"}`, []string{"open", "caption", "finish"}, false},
		{"cancel", caption + `{"kind":"cancel"}`, []string{"open", "caption", "cancel"}, false},
		{"lost-finish", caption + `{"kind":"finish"}`, []string{"open", "caption", "finish"}, true},
		{"checkpoint-failed", caption + `{"kind":"finish"}`, []string{"open", "caption", "finish"}, true},
		{"truncated", caption, []string{"open", "caption", "cancel"}, true},
		{"malformed", caption + `{"kind":"finish","kind":"cancel"}`, []string{"open", "caption", "cancel"}, true},
		{"foreign-token", caption + `{"kind":"finish","continuation":"other"}`, []string{"open", "caption", "cancel"}, true},
		{"forged-open", `{"kind":"open","hold_if_yes":"other"}`, nil, true},
		{"oversized", strings.Repeat("x", timingapi.MaxStepBytes+1), nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var kinds []string
			mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				if r.Method != "POST" || r.URL.Path != "/api/swarms/test/voice-timing" ||
					r.Header.Get("Authorization") != "Bearer operator-token" || r.Header.Get("X-Ada-Api-Key") != "" {
					t.Error("incorrect timing endpoint or authorization")
				}
				raw, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
				}
				step, err := timingapi.Parse(raw, false)
				if err != nil {
					t.Error(err)
				}
				kinds = append(kinds, step.Kind)
				var out timingapi.Reply
				switch step.Kind {
				case "open":
					if step.HoldIfYes != "review" {
						t.Error("wrong hold target")
					}
					out.Status, out.Continuation = "open", "private-first"
				case "caption":
					if step.Continuation != "private-first" || step.Text != "together" {
						t.Error("incorrect continuation or caption")
					}
					out.Status, out.Verdict, out.Continuation = "preview", "yes", "private-next"
				case "cancel", "finish":
					if step.Continuation != "private-next" {
						t.Error("incorrect terminal continuation")
					}
					if tc.name == "lost-finish" {
						http.Error(w, "do not echo private-body", http.StatusBadGateway)
						return
					}
					if step.Kind == "cancel" {
						out.Status = "cancelled"
					} else {
						out.Status, out.Verdict = "final", "yes"
						out.Applied, out.Checkpoint = true, tc.name != "checkpoint-failed"
					}
				default:
					t.Errorf("unexpected step %s", step.Kind)
				}
				_ = json.NewEncoder(w).Encode(out)
			}))
			defer mock.Close()
			var out bytes.Buffer
			c := timingClient{http: mock.Client(), path: mock.URL + "/api/swarms/test/voice-timing", token: "operator-token"}
			err := c.run(t.Context(), "review", strings.NewReader(tc.input), &out)
			if (err != nil) != tc.wantErr {
				t.Fatalf("error %v, wantErr %v", err, tc.wantErr)
			}
			mu.Lock()
			defer mu.Unlock()
			if !reflect.DeepEqual(kinds, tc.wantKinds) {
				t.Fatalf("got %v, want %v", kinds, tc.wantKinds)
			}
			if strings.Contains(out.String(), "private-") || strings.Contains(out.String(), "together") || strings.Contains(out.String(), "operator-token") ||
				err != nil && strings.Contains(err.Error(), "private-") {
				t.Fatal("media, token or raw error disclosed")
			}
			if tc.name == "finish" {
				var first, final timingapi.Reply
				d := json.NewDecoder(&out)
				if d.Decode(&first) != nil || d.Decode(&final) != nil || d.Decode(&final) != io.EOF || first.Status != "preview" || final.Status != "final" || !final.Applied || !final.Checkpoint {
					t.Fatal("expected preview then committed final")
				}
			}
		})
	}
}
