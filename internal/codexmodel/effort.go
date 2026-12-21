package codexmodel

import (
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

// SplitEffort separates an explicit reasoning effort from a model ID or label.
// Effort names come from model/list and can expand independently of the CLI.
func SplitEffort(query string) (string, string) {
	query = strings.TrimSpace(query)
	if strings.HasPrefix(strings.ToLower(query), "auto:") {
		return query, ""
	}
	index := strings.LastIndexAny(query, ":@")
	end := len(query)
	if strings.HasSuffix(query, ")") {
		index = strings.LastIndex(query, "(")
		end--
	}
	if index <= 0 {
		return query, ""
	}
	effort := strings.ToLower(strings.TrimSpace(query[index+1 : end]))
	if effort == "" || strings.ContainsAny(effort, " \t\r\n:@()") {
		return query, ""
	}
	if effort == "med" {
		effort = "medium"
	}
	return strings.TrimSpace(query[:index]), effort
}

func SupportsEffort(model lsclient.ModelInfo, effort string) bool {
	return effort == "" || effort == model.DefaultReasoningEffort || slices.Contains(model.SupportedReasoningEfforts, effort)
}

// TierEffort picks the closest reasoning effort the selected model advertises.
// When two levels are equally close, prefer the lower one for the task budget.
func TierEffort(tier string, model lsclient.ModelInfo) string {
	levels := []string{"none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra"}
	target := "medium"
	switch tier {
	case "trivial":
		target = "low"
	case "complex":
		target = "high"
	case "critical":
		target = "xhigh"
	}
	index := slices.Index(levels, target)
	for distance := 0; distance < len(levels); distance++ {
		for _, i := range []int{index - distance, index + distance} {
			if i >= 0 && i < len(levels) && slices.Contains(model.SupportedReasoningEfforts, levels[i]) {
				return levels[i]
			}
		}
	}
	if model.DefaultReasoningEffort != "" || len(model.SupportedReasoningEfforts) == 0 {
		return model.DefaultReasoningEffort
	}
	return model.SupportedReasoningEfforts[0]
}
