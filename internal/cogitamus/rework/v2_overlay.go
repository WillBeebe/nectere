package rework

import (
	"fmt"
	"math"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

const (
	// maxOverlayWeightAbs caps Rework Predictor v2 weights and calibration bias
	// against extreme finite floats that can saturate logits.
	maxOverlayWeightAbs = 100.0
	// maxOverlayTemperature caps Platt scaling temperature to sane positive values.
	maxOverlayTemperature = 100.0
)

// ValidateModelV2 validates an injected or overlay-loaded ModelV2 without
// modifying embedded defaults.
func ValidateModelV2(m ModelV2) error {
	if err := m.Validate(); err != nil {
		return err
	}
	if m.EffortBPS > 10000 {
		return fmt.Errorf("rework v2: effort_bps=%d exceeds 10000", m.EffortBPS)
	}
	if m.Samples < 0 || m.Revisions < 0 || m.Revisions > m.Samples {
		return fmt.Errorf("rework v2: invalid sample counts samples=%d revisions=%d", m.Samples, m.Revisions)
	}
	if m.Temperature > maxOverlayTemperature {
		return fmt.Errorf("rework v2: temperature=%g exceeds max %g", m.Temperature, maxOverlayTemperature)
	}
	if math.Abs(m.CalibrationBias) > maxOverlayWeightAbs {
		return fmt.Errorf("rework v2: calibration_bias=%g exceeds abs max %g", m.CalibrationBias, maxOverlayWeightAbs)
	}
	for i, w := range m.Weights {
		if math.IsNaN(w) || math.IsInf(w, 0) || math.Abs(w) > maxOverlayWeightAbs {
			return fmt.Errorf("rework v2: weight[%d]=%g out of finite bounds [-%g, %g]", i, w, maxOverlayWeightAbs, maxOverlayWeightAbs)
		}
	}
	return nil
}

// CloneModelV2 returns an isolated value copy of a ModelV2.
func CloneModelV2(m ModelV2) ModelV2 {
	return m
}

// PredictV2WithModelAndStarter validates the injected ModelV2 (failing closed
// to DefaultModelV2 if invalid), optionally derives a fail-closed starter
// prior from bundle without mutating the caller's TaskBriefFeatures or package
// defaults, and evaluates Rework Predictor v2.
func PredictV2WithModelAndStarter(
	m ModelV2,
	modelVersion string,
	f TaskBriefFeatures,
	bundle *startermemoria.StarterBundle,
	localCounts []float64,
	env startermemoria.CompatEnv,
	nowUnix int64,
	cfg startermemoria.BlendConfig,
) ResultV2 {
	fCopy := f
	if err := ValidateModelV2(m); err != nil {
		fallbackVer := VersionV2()
		return PredictV2WithModel(DefaultModelV2(), fallbackVer, fCopy)
	}
	if bundle != nil {
		fCopy.StarterPrior = StarterPriorFromBundle(fCopy, bundle, localCounts, env, nowUnix, cfg)
	}
	if modelVersion == "" {
		if digest, err := ModelV2Digest(m); err == nil && digest != "" {
			modelVersion = digest
		} else {
			modelVersion = "overlay-v2"
		}
	}
	return PredictV2WithModel(m, modelVersion, fCopy)
}
