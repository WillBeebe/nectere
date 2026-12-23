package sqliteutil

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

// Str extracts a trimmed string representation from a dynamic row map value.
func Str(m map[string]any, keys ...string) string {
	for _, k := range keys {
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch t := v.(type) {
		case string:
			if s := strings.TrimSpace(t); s != "" {
				return s
			}
		case []byte:
			if s := strings.TrimSpace(string(t)); s != "" {
				return s
			}
		default:
			if s := strings.TrimSpace(fmt.Sprint(t)); s != "" {
				return s
			}
		}
	}
	return ""
}

// RawStr returns the first key present with a non-nil value converted to trimmed string (including empty).
func RawStr(m map[string]any, k string) string {
	v, ok := m[k]
	if !ok || v == nil {
		return ""
	}
	switch t := v.(type) {
	case string:
		return strings.TrimSpace(t)
	case []byte:
		return strings.TrimSpace(string(t))
	default:
		return strings.TrimSpace(fmt.Sprint(t))
	}
}

// Int extracts an integer from a dynamic row map value, returning defVal if absent/unparseable.
func Int(m map[string]any, k string, defVal int64) int64 {
	v, ok := IntOpt(m, k)
	if !ok {
		return defVal
	}
	return v
}

// IntOpt extracts an optional integer from a dynamic row map value.
func IntOpt(m map[string]any, k string) (int64, bool) {
	v, ok := m[k]
	if !ok || v == nil {
		return 0, false
	}
	switch t := v.(type) {
	case int64:
		return t, true
	case int:
		return int64(t), true
	case float64:
		if math.IsNaN(t) || math.IsInf(t, 0) {
			return 0, false
		}
		return int64(t), true
	case bool:
		if t {
			return 1, true
		}
		return 0, true
	case string:
		s := strings.TrimSpace(t)
		if s == "" {
			return 0, false
		}
		if iv, err := strconv.ParseInt(s, 10, 64); err == nil {
			return iv, true
		}
		if fv, err := strconv.ParseFloat(s, 64); err == nil && !math.IsNaN(fv) && !math.IsInf(fv, 0) {
			return int64(fv), true
		}
		return 0, false
	default:
		return 0, false
	}
}

// Float extracts a finite float64 from a dynamic row map value.
func Float(m map[string]any, k string, defVal float64) float64 {
	v, ok := FloatOpt(m, k)
	if !ok {
		return defVal
	}
	return v
}

// FloatOpt extracts an optional finite float64 from a dynamic row map value.
func FloatOpt(m map[string]any, k string) (float64, bool) {
	v, ok := m[k]
	if !ok || v == nil {
		return 0, false
	}
	switch t := v.(type) {
	case float64:
		if math.IsNaN(t) || math.IsInf(t, 0) {
			return 0, false
		}
		return t, true
	case float32:
		f := float64(t)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, false
		}
		return f, true
	case int64:
		return float64(t), true
	case int:
		return float64(t), true
	case bool:
		if t {
			return 1, true
		}
		return 0, true
	case string:
		s := strings.TrimSpace(t)
		if s == "" {
			return 0, false
		}
		if fv, err := strconv.ParseFloat(s, 64); err == nil && !math.IsNaN(fv) && !math.IsInf(fv, 0) {
			return fv, true
		}
		return 0, false
	default:
		return 0, false
	}
}

// BoolOpt extracts an optional boolean from dynamic integer/bool/string values.
func BoolOpt(m map[string]any, k string) *bool {
	v, ok := m[k]
	if !ok || v == nil {
		return nil
	}
	switch t := v.(type) {
	case bool:
		b := t
		return &b
	case int64:
		b := t != 0
		return &b
	case int:
		b := t != 0
		return &b
	case float64:
		if math.IsNaN(t) || math.IsInf(t, 0) {
			return nil
		}
		b := t != 0
		return &b
	case string:
		switch strings.ToLower(strings.TrimSpace(t)) {
		case "1", "true", "yes", "y", "pass", "passed", "accepted":
			b := true
			return &b
		case "0", "false", "no", "n", "fail", "failed", "rejected":
			b := false
			return &b
		}
	}
	return nil
}

// ComputeTwoArmSRM runs Pearson chi-square test (1 df) for Sample Ratio Mismatch.
// Returns chi2, p-value via erfc(sqrt(chi2/2)), and srm_detected (p < alpha).
func ComputeTwoArmSRM(controlN, treatN int, expectedTreatPct, alpha float64) (chi2, pValue float64, detected bool) {
	total := controlN + treatN
	if total <= 0 || expectedTreatPct <= 0 || expectedTreatPct >= 100 {
		return 0, 1.0, false
	}
	pTreat := expectedTreatPct / 100.0
	pCtrl := 1.0 - pTreat
	expTreat := float64(total) * pTreat
	expCtrl := float64(total) * pCtrl
	if expTreat <= 0 || expCtrl <= 0 {
		return 0, 1.0, false
	}
	dc := float64(controlN) - expCtrl
	dt := float64(treatN) - expTreat
	chi2 = (dc*dc)/expCtrl + (dt*dt)/expTreat
	pValue = math.Erfc(math.Sqrt(chi2 / 2.0))
	return chi2, pValue, pValue < alpha
}
