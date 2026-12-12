package coordinator

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
)

// GoalGateVerdict is the coordinator's explicit decision about a node's work.
type GoalGateVerdict struct {
	Verdict      string `json:"verdict"`
	ReplyToAgent string `json:"reply_to_agent"`
	Assessment   string `json:"assessment"`
}

// ParseGoalGateVerdict accepts the structured response requested by both goal
// gate paths. A single Markdown JSON fence remains tolerated, but
// missing, malformed, and unknown decisions must never imply acceptance.
func ParseGoalGateVerdict(reply string) (GoalGateVerdict, error) {
	var v GoalGateVerdict
	raw := strings.TrimSpace(reply)
	if match := goalGateJSONFence.FindStringSubmatch(raw); match != nil {
		raw = match[1]
	}
	if raw == "" {
		return v, fmt.Errorf("invalid coordinator goal-gate review: expected a JSON object")
	}
	if err := json.Unmarshal([]byte(raw), &v); err != nil {
		return GoalGateVerdict{}, fmt.Errorf("invalid coordinator goal-gate review: %w", err)
	}
	v.Verdict = strings.ToUpper(strings.TrimSpace(v.Verdict))
	switch v.Verdict {
	case "ACCEPT", "CONTINUE", "REJECT":
		return v, nil
	default:
		return GoalGateVerdict{}, fmt.Errorf("invalid coordinator goal-gate verdict %q: want ACCEPT, CONTINUE, or REJECT", v.Verdict)
	}
}

var goalGateJSONFence = regexp.MustCompile("(?s)^```(?:json)?\\s*(\\{.*\\})\\s*```$")
