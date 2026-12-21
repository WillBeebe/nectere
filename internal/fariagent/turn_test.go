//go:build !google3

package fariagent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/fari"
)

func isolatedTurns(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	t.Setenv("HOME", filepath.Join(dir, "nonexistent"))
	t.Setenv("NECTERE_STORE_BACKEND", "must-not-inherit")
	t.Cleanup(func() {
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
			t.Errorf("turn left private state behind: %v, %v", entries, err)
		}
	})
}

func TestTurnSignedRoundTrip(t *testing.T) {
	isolatedTurns(t)
	seen := map[string]bool{}
	for _, size := range []int{1, fari.MaxTokensV1, fari.MaxTokensV1 + 1, fari.MaxStreamTokensV1} {
		input := slices.Repeat([]uint16{0, 65535, 0xfd41, 42}, (size+3)/4)[:size]
		reply := slices.Repeat([]uint16{65535, 0}, fari.MaxTokensV1/2)
		calls := 0
		result, err := Turn(t.Context(), "reader", input, func(ctx context.Context, got []uint16) ([]uint16, error) {
			calls++
			if ctx.Err() != nil || !slices.Equal(input, got) {
				t.Fatalf("worker read %d tokens, expected %d unchanged", len(got), size)
			}
			got[0]++
			if input[0] != 0 {
				t.Fatal("callback received caller storage instead of a detached frame")
			}
			return reply, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if calls != 1 || result.Member != "reader" || !strings.HasPrefix(result.SwarmID, "swm-") || !slices.Equal(result.Tokens, reply) {
			t.Fatalf("invalid turn for %d input tokens (%d calls)", size, calls)
		}
		reply[0] = 0
		if result.Tokens[0] != 65535 {
			t.Fatal("returned callback storage instead of a verified answer")
		}
		for _, id := range []string{result.SwarmID, result.MemberID, result.RequestID, result.ReplyID, result.Root} {
			if id == "" || seen[id] {
				t.Fatal("missing or reused swarm, member or frame identity")
			}
			seen[id] = true
		}
	}
}

func TestTurnObservedMultipart(t *testing.T) {
	isolatedTurns(t)
	input := append(slices.Repeat([]uint16{42}, fari.MaxTokensV1), 0, 65535)
	var frames []fari.Frame
	var id string
	result, err := TurnObserved(t.Context(), "calculator", input, func(_ context.Context, tokens []uint16) ([]uint16, error) {
		if len(frames) != 2 || !slices.Equal(tokens, input) {
			t.Fatal("worker read was not verified before inference or the observer altered the request")
		}
		return []uint16{42}, nil
	}, func(swarmID, from, to string, frame fari.Frame) {
		if id != "" && id != swarmID {
			t.Fatal("recorded turns crossed swarms")
		}
		id = swarmID
		if frame.Kind == "refer" {
			if from != "calculator" || to != "gateway" {
				t.Fatal("wrong reply route")
			}
		} else if from != "gateway" || to != "calculator" {
			t.Fatal("wrong request route")
		}
		saved := frame
		saved.Tokens = slices.Clone(frame.Tokens)
		frames = append(frames, saved)
		frame.Tokens[0]++ // An observer cannot change the verified message.
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(frames) != 3 || id != result.SwarmID || frames[0].Kind != "part" || frames[1].Kind != "end" ||
		!slices.Equal(frames[0].Tokens, input[:fari.MaxTokensV1]) || !slices.Equal(frames[1].Tokens, []uint16{0, 65535}) ||
		frames[1].ID != result.RequestID || frames[2].ReplyTo != result.RequestID || frames[2].ID != result.ReplyID ||
		frames[2].Root != result.Root || !slices.Equal(result.Tokens, []uint16{42}) {
		t.Fatal("expected one copy of each signed chunk followed by the verified answer")
	}
}

func TestTurnRejectsInvalidInputsBeforeInference(t *testing.T) {
	isolatedTurns(t)
	unexpected := func(context.Context, []uint16) ([]uint16, error) {
		t.Fatal("invalid request reached inference")
		return nil, nil
	}
	for _, name := range []string{"", "gateway", "coordinator", "all", "reader/other", "@reader", strings.Repeat("r", 29)} {
		if _, err := Turn(t.Context(), name, []uint16{1}, unexpected); err == nil {
			t.Errorf("accepted worker %q", name)
		}
	}
	for _, msg := range [][]uint16{nil, make([]uint16, fari.MaxStreamTokensV1+1)} {
		if _, err := Turn(t.Context(), "reader", msg, unexpected); err == nil {
			t.Errorf("accepted %d input tokens", len(msg))
		}
	}
	if _, err := Turn(t.Context(), "reader", []uint16{1}, nil); err == nil {
		t.Fatal("accepted missing answer function")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Turn(ctx, "reader", []uint16{1}, unexpected); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled turn: %v", err)
	}
}

func TestTurnNeverPublishesFailedAnswers(t *testing.T) {
	isolatedTurns(t)
	failure := errors.New("inference failed")
	for _, tc := range []struct {
		reply  []uint16
		err    error
		cancel bool
	}{
		{},
		{reply: make([]uint16, fari.MaxTokensV1+1)},
		{reply: []uint16{1}, err: failure},
		{reply: []uint16{2}, cancel: true},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		calls := 0
		got, err := Turn(ctx, "reader", []uint16{10}, func(context.Context, []uint16) ([]uint16, error) {
			calls++
			if tc.cancel {
				cancel()
			}
			return tc.reply, tc.err
		})
		cancel()
		if calls != 1 || err == nil || got.ReplyID != "" || got.Tokens != nil {
			t.Fatalf("failed answer published or retried, calls=%d err=%v", calls, err)
		}
		if tc.cancel && !errors.Is(err, context.Canceled) || tc.err != nil && !errors.Is(err, tc.err) {
			t.Fatalf("lost failure cause: %v", err)
		}
	}
}
