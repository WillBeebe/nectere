package runtime

import (
	"encoding/json"
	"fmt"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func sanitizeName(s string) string { return model.SanitizeName(s) }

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
