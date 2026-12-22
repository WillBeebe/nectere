package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

const lunaModel = "gpt-6-luna"

type modelAnswer struct {
	Model     string
	ElapsedMS int64
	answer
}

// One transcription, the same three frames, and independent Memoria sessions.
// Each model is allowed to succeed even if the other fails or times out.
func (c *conversation) respondComparison(ctx context.Context, text string, q question, endpoint string, luna visionFunc) answer {
	var results [2]modelAnswer
	done := make(chan int, 2)
	go func() {
		start := time.Now()
		a := c.respond(ctx, text, q, endpoint)
		results[0] = modelAnswer{Model: "Qwen", ElapsedMS: time.Since(start).Milliseconds(), answer: a}
		done <- 0
	}()
	go func() {
		start := time.Now()
		a := replyWithMemory(ctx, &c.lunaMemory, text, q, luna)
		results[1] = modelAnswer{Model: "Luna", ElapsedMS: time.Since(start).Milliseconds(), answer: a}
		done <- 1
	}()
	<-done
	<-done
	var spoken []string
	for _, r := range results {
		if r.Problem == "" && r.Response != "" {
			spoken = append(spoken, r.Model+" says: "+r.Response)
		}
	}
	return answer{Heard: text, Models: results[:], Response: strings.Join(spoken, "\n")}
}

// lunaVision uses the installed and already authenticated OpenAI Codex client
// with an ephemeral thread. The Linux receiver holds the attachments and
// result in a private RAM-backed directory for the duration of this call.
func lunaVision(ctx context.Context, prompt string, images [][]byte) (string, error) {
	return lunaStructured(ctx, instructions+"\nReturn only a JSON answer and focus conforming to the schema. Use only the attached images and the question. Answer directly without tools, file reads or other actions.\nQuestion: "+prompt, responseFormat(), images)
}

func lunaStructured(ctx context.Context, prompt string, format obj, images [][]byte) (string, error) {
	dir, err := os.MkdirTemp("/dev/shm", "nectere-luna-")
	if err != nil {
		return "", errors.New("Luna's temporary image storage is unavailable.")
	}
	defer os.RemoveAll(dir)
	schema, err := json.Marshal(format)
	if err != nil {
		return "", errors.New("Could not prepare Luna's reply format.")
	}
	schemaPath := filepath.Join(dir, "schema.json")
	if err := os.WriteFile(schemaPath, schema, 0600); err != nil {
		return "", errors.New("Could not prepare Luna's reply format.")
	}
	resultPath := filepath.Join(dir, "answer.json")
	args := []string{"exec", "--ignore-user-config", "--no-subagents", "--ephemeral", "--sandbox", "read-only", "--skip-git-repo-check", "-m", lunaModel, "-c", `model_reasoning_effort="low"`, "--output-schema", schemaPath, "--output-last-message", resultPath}
	for i, frame := range images {
		path := filepath.Join(dir, fmt.Sprintf("frame-%d.jpg", i))
		if err := os.WriteFile(path, frame, 0600); err != nil {
			return "", errors.New("Could not prepare Luna's images.")
		}
		args = append(args, "--image", path)
	}
	// End option parsing so the last variadic --image argument cannot consume
	// the spoken question as another image path.
	args = append(args, "--", prompt)
	cmd := exec.CommandContext(ctx, "codex", args...)
	cmd.Dir = dir
	cmd.Stdout, cmd.Stderr = io.Discard, io.Discard
	if err := cmd.Run(); err != nil {
		return "", errors.New("Luna did not complete this turn. Check the OpenAI connection.")
	}
	f, err := os.Open(resultPath)
	if err != nil {
		return "", errors.New("Luna did not return a reply.")
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, 65537))
	if err != nil || len(data) > 65536 {
		return "", errors.New("Luna's reply was too large.")
	}
	return string(data), nil
}
