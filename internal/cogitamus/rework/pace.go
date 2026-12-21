package rework

import (
	"github.com/WillBeebe/nectere/v2/cogitamus/forgetting"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework/internal/pace"
)

// Pace is a prospective coding intervention. The imported disagreement
// predictor is a caution signal, never an estimate of actual patch accuracy.
func Pace(flag bool, f forgetting.Forecast, short bool) string {
	m, err := pace.Choose(flag || f.Check, f.Checks >= 4, f.RiskPPM <= 150000, short)
	if err != nil {
		return "steady"
	}
	switch m {
	case pace.ModeGuard:
		return "guard"
	case pace.ModeEconomize:
		return "economize"
	case pace.ModeReview:
		return "review"
	}
	return "steady"
}
