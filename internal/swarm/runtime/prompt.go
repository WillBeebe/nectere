package runtime

import (
	"fmt"
	"strings"
)

type WakePrefixes struct{ Swarm, Steering, Kickoff string }

// PrepareWakePrompt is pure. The facade resolves current prefixes before calling it.
func PrepareWakePrompt(swarmID string, seq uint64, reason string, actions []string, p WakePrefixes) string {
	header := fmt.Sprintf("[Nectere Wake #%d]", seq)
	if p.Swarm != "" {
		header = fmt.Sprintf("[Nectere Wake %s #%d]", p.Swarm, seq)
	}
	var prompt string
	if len(actions) > 0 {
		prompt = fmt.Sprintf("%s %s\n%s\nExecute the MCP action(s) above directly (no extra `nex_board_read` needed unless you need surrounding chat).", header, reason, strings.Join(actions, "\n"))
	} else if p.Swarm != "" {
		prompt = fmt.Sprintf("%s %s. Call `nex_board_read(swarm_id=%q, unread_only=true)` (or `nex_swarm_status(swarm_id=%q)` if needed) and continue your role.", header, reason, swarmID, swarmID)
	} else {
		prompt = fmt.Sprintf("%s %s. Call `nex_board_read(unread_only=true)` (or `nex_swarm_status` if needed) and continue your role.", header, reason)
	}
	if p.Steering != "" {
		prompt = p.Steering + "\n\n" + prompt
	}
	if p.Kickoff != "" {
		prompt = p.Kickoff + "\n\n" + prompt
	}
	return prompt
}
