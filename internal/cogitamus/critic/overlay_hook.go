package critic

import (
	"fmt"
	"math"
)

const (
	// maxOverlayWeightAbs caps Evidence Critic head weights and calibration bias
	// against extreme finite floats that can saturate logits.
	maxOverlayWeightAbs = 100.0
	// maxOverlayTemperature caps Platt scaling temperature to sane positive values.
	maxOverlayTemperature = 100.0
)

// PanelWeights is the portable weight bundle type for the Evidence Critic
// panel, matching PanelModel so signed overlays and trainers interoperate
// without extra adapters.
type PanelWeights = PanelModel

// DefaultPanelWeights returns an isolated copy of the embedded public Evidence
// Critic PanelModel baseline.
func DefaultPanelWeights() PanelWeights {
	return DefaultModel()
}

// ValidatePanelWeights strictly validates injected or overlay-loaded Evidence
// Critic panel weights without mutating embedded defaults.
func ValidatePanelWeights(w PanelWeights) error {
	if err := w.Validate(); err != nil {
		return err
	}
	if w.DisagreeDeltaBPS > 10000 {
		return fmt.Errorf("critic: disagree_delta_bps=%d exceeds 10000", w.DisagreeDeltaBPS)
	}
	if err := validateHeadBounds("primary", w.Primary); err != nil {
		return err
	}
	if err := validateHeadBounds("tiebreaker", w.TieBreaker); err != nil {
		return err
	}
	return nil
}

func validateHeadBounds(role string, h HeadModel) error {
	if h.CheckThresholdBPS > 10000 {
		return fmt.Errorf("critic: %s check_threshold_bps=%d exceeds 10000", role, h.CheckThresholdBPS)
	}
	if h.Samples < 0 || h.Defects < 0 || h.Defects > h.Samples {
		return fmt.Errorf("critic: %s invalid sample counts samples=%d defects=%d", role, h.Samples, h.Defects)
	}
	if h.Temperature > maxOverlayTemperature {
		return fmt.Errorf("critic: %s temperature=%g exceeds max %g", role, h.Temperature, maxOverlayTemperature)
	}
	if math.Abs(h.CalibrationBias) > maxOverlayWeightAbs {
		return fmt.Errorf("critic: %s calibration_bias=%g exceeds abs max %g", role, h.CalibrationBias, maxOverlayWeightAbs)
	}
	for i, wt := range h.Weights {
		if math.IsNaN(wt) || math.IsInf(wt, 0) || math.Abs(wt) > maxOverlayWeightAbs {
			return fmt.Errorf("critic: %s weight[%d]=%g out of finite bounds [-%g, %g]", role, i, wt, maxOverlayWeightAbs, maxOverlayWeightAbs)
		}
	}
	return nil
}

// NewPanelWithWeights validates w and constructs an isolated Evidence Critic
// panel without mutating DefaultPanel or DefaultModel. When modelVersion is
// empty, NewPanelWithModel derives the SHA-256 digest of w.
func NewPanelWithWeights(w PanelWeights, modelVersion string, alwaysConsultThird bool) (*Panel, error) {
	if err := ValidatePanelWeights(w); err != nil {
		return nil, err
	}
	return NewPanelWithModel(w, modelVersion, alwaysConsultThird)
}
