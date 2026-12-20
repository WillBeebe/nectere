package main

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

type fake func(*http.Request) (*http.Response, error)

func (f fake) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func sample(model string) string {
	return `{"model":"` + model + `","goal":"cooperate/v1 ` + strings.Repeat("7", 64) + `","prompt":"hello","schema":{"type":"object","required":["Action"],"properties":{"Action":{"type":"string"}}}}`
}

const response = `{"model":"qwen3:8b","done":true,"done_reason":"stop","message":{"role":"assistant","content":" {\"Action\":\"rest\"}\n"}}`

func reply(body string) *http.Response {
	return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}
}

func TestSignedLocalTurn(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	for _, model := range []string{"qwen3:8b", "gemma3:4b"} {
		calls := 0
		r, err := execute(strings.NewReader(sample(model)), 11435, fake(func(req *http.Request) (*http.Response, error) {
			calls++
			if req.URL.String() != "http://127.0.0.1:11435/api/chat" || req.Method != "POST" || req.Header.Get("Content-Type") != "application/json" {
				t.Fatal("wrong endpoint")
			}
			stores, err := filepath.Glob(filepath.Join(tmp, "nectere-turn-*", "local-*", "protocols", "*"))
			if err != nil || len(stores) == 0 {
				t.Fatal("no protocol store before inference")
			}
			var msg struct {
				Model         string
				Messages      []struct{ Role, Content string }
				Options       map[string]float64
				Format        map[string]any
				Think, Stream *bool
			}
			if json.NewDecoder(req.Body).Decode(&msg) != nil || msg.Stream == nil || *msg.Stream || msg.Model != model || len(msg.Messages) != 1 || msg.Messages[0].Content != "hello" || msg.Messages[0].Role != "user" || msg.Format["type"] != "object" ||
				msg.Options["num_ctx"] != 16384 || msg.Options["temperature"] != 0.65 || msg.Options["num_predict"] != 560 {
				t.Fatal("unexpected request")
			}
			if (msg.Think != nil) != (model == "qwen3:8b") || msg.Think != nil && *msg.Think {
				t.Fatal("wrong thinking policy")
			}
			return reply(strings.Replace(response, "qwen3:8b", model, 1)), nil
		}))
		if err != nil {
			t.Fatal(err)
		}
		n := r.Nodes["answer"]
		if calls != 1 || len(r.Nodes) != 1 || r.ID == "" || n.Status != "completed" || n.Model != model || n.Output != " {\"Action\":\"rest\"}\n" || n.Final == nil {
			t.Fatal("unexpected run")
		}
		var p nex.TaskHandoffV3
		if err = json.Unmarshal(n.Final.HandoffJSON, &p); err != nil {
			t.Fatal(err)
		}
		want := nex.Hash("local-turn/v1 " + model + " 2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824")
		if p.Task.Nonce != "answer" || p.Task.Purpose != "cooperate/v1 "+strings.Repeat("7", 64) || p.Task.AcceptanceHash != want {
			t.Fatal("wrong task binding")
		}
		v, _, err := nex.VerifyTaskHandoffV3(p, nex.TaskHandoffV3Pins{ExpectedTaskID: n.Final.TaskID, ExpectedResultHash: nex.Hash(n.Final.Result)})
		if err != nil || v.Outcome != nex.TaskAccepted || len(v.Artifacts) != 1 || v.Artifacts[0].Digest != n.Final.Digest || v.Artifacts[0].Slot != "output" {
			t.Fatal("unverified completion")
		}
		files, err := os.ReadDir(tmp)
		if err != nil || len(files) != 0 {
			t.Fatal("run directory retained")
		}
	}
}

func TestNoSuppliedResultsOrEndpoints(t *testing.T) {
	in := sample("qwen3:8b")
	badTransport := fake(func(*http.Request) (*http.Response, error) { t.Fatal("unexpected request"); return nil, nil })
	for _, raw := range []string{
		in + in, strings.Replace(in, `{"model"`, `{"result":"forged","model"`, 1),
		strings.Replace(in, `{"model"`, `{"model":"other","model"`, 1),
		strings.Replace(in, `{"model"`, `{"url":"http://other","model"`, 1),
		strings.Replace(in, "cooperate/v1", "forged", 1), strings.Replace(in, "hello", " ", 1),
		strings.Repeat(" ", maxEnvelope) + in,
	} {
		if r, err := execute(strings.NewReader(raw), 11434, badTransport); err == nil || r != nil {
			t.Fatal("accepted invalid request")
		}
	}
	for _, port := range []int{-1, 0, 65536} {
		if r, err := execute(strings.NewReader(in), port, badTransport); err == nil || r != nil {
			t.Fatal("accepted invalid port")
		}
	}
}

func TestIncompleteRepliesAndRedirects(t *testing.T) {
	req, err := readTask(strings.NewReader(sample("qwen3:8b")))
	if err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{
		response + response, strings.Repeat(" ", maxEnvelope) + response,
		strings.Replace(response, "true", "false", 1),
		strings.Replace(response, "stop", "length", 1),
		strings.Replace(response, "qwen3:8b", "other", 1),
		strings.Replace(response, "assistant", "user", 1),
		strings.Replace(response, `"content":`, `"tool_calls":[{}],"content":`, 1),
		strings.Replace(response, ` {\"Action\":\"rest\"}\n`, ``, 1),
	} {
		if _, e := infer(req, 11434, fake(func(*http.Request) (*http.Response, error) { return reply(body), nil })); e == nil {
			t.Fatal("accepted invalid response")
		}
	}
	calls := 0
	r, err := execute(strings.NewReader(sample("qwen3:8b")), 11434, fake(func(*http.Request) (*http.Response, error) {
		calls++
		res := reply("sensitive error text")
		res.StatusCode = http.StatusTemporaryRedirect
		res.Header = http.Header{"Location": {"http://other/"}}
		return res, nil
	}))
	if calls != 1 || r != nil || err == nil || strings.Contains(err.Error(), "sensitive") {
		t.Fatal("followed redirect, leaked error or returned a result")
	}
}
