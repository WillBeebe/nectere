package swarm

import (
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestClaude56Checkpoints(t *testing.T) {
	for enum, want := range map[string]string{
		"claude-opus-5-6":             "claude-opus-5.6",
		"anthropic/claude-sonnet-5-6": "claude-sonnet-5.6",
		"claude-opus-5-5":             "claude-opus-5.5",
		"anthropic/claude-sonnet-5-5": "claude-sonnet-5.5",
	} {
		if got := inferAnthropicCheckpointSlug(enum, tokenizeModelText(enum)); got != want {
			t.Errorf("checkpoint(%q) = %q, want %q", enum, got, want)
		}
	}
}

func TestOpenCodeAffinityPrefersClaude56(t *testing.T) {
	score := func(enum string) int {
		return openCodeCapabilityAffinity(lsclient.ModelInfo{ModelEnum: enum})
	}
	for _, line := range []string{"opus", "sonnet"} {
		newer, older := "anthropic/claude-"+line+"-5-6", "anthropic/claude-"+line+"-5-5"
		if score(newer) <= score(older) {
			t.Errorf("%s scored %d, want above %s (%d)", newer, score(newer), older, score(older))
		}
	}
}
