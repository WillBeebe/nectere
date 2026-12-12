package runtime

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/WillBeebe/nectere/internal/lsclient"
)

func sanitizeName(s string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(s) {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-")
	if len(out) > 60 {
		out = out[:60]
	}
	return out
}

func shortStr(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

// PrepareSupervisorPrompt formats the host instruction without state or I/O.
func PrepareSupervisorPrompt(swarmID, goal, member string, questions []lsclient.AskQuestionEntry) string {
	qBytes, _ := json.MarshalIndent(questions, "", "  ")
	return fmt.Sprintf(`ASK_QUESTION_INTERCEPT (NEXUM SWARM)

Swarm ID: %s
Swarm Goal: %s
Worker: @%s

The worker paused on ask_question:
%s

Make the pragmatic, goal-aligned decision autonomously so the swarm keeps moving.
Respond ONLY with valid JSON:
{
  "answers": [
    {
      "question_index": 0,
      "selected_option_ids": ["<option id if picking from options>"],
      "write_in_response": "<concise answer>"
    }
  ]
}`, swarmID, goal, member, string(qBytes))

}
