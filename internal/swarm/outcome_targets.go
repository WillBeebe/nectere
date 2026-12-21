package swarm

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

// DeliveryTargetRequest is transient, unlike model.DeliveryTarget. It never
// changes the signed goal, permits an effect, or installs a destination.
type DeliveryTargetRequest struct {
	Namespace           string `json:"namespace"`
	Target              string `json:"target"`
	ExpectedInputSHA256 string `json:"expected_input_sha256,omitempty"`
	Required            *bool  `json:"required,omitempty"`
}

// Reject misspelled pins instead of silently treating the target as unpinned.
func (r *DeliveryTargetRequest) UnmarshalJSON(data []byte) error {
	var v struct {
		Namespace string          `json:"namespace"`
		Target    string          `json:"target"`
		Pin       json.RawMessage `json:"expected_input_sha256"`
		Required  *bool           `json:"required"`
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(&v); err != nil {
		return fmt.Errorf("invalid delivery_targets entry, expected namespace, target, optional required and expected_input_sha256")
	}
	var pin string
	if v.Pin != nil && (json.Unmarshal(v.Pin, &pin) != nil || pin == "") {
		return fmt.Errorf("delivery_targets expected_input_sha256 must be a nonempty digest when supplied")
	}
	*r = DeliveryTargetRequest{Namespace: v.Namespace, Target: v.Target, ExpectedInputSHA256: pin, Required: v.Required}
	return nil
}

func deliveryTargetDigest(target string) string {
	digest := sha256.Sum256([]byte(target))
	return hex.EncodeToString(digest[:])
}

func normalizeDeliveryTargets(requests []DeliveryTargetRequest) ([]model.DeliveryTarget, error) {
	if len(requests) == 0 {
		return nil, nil
	}
	if len(requests) > 8 {
		return nil, fmt.Errorf("delivery_targets supports at most 8 destinations")
	}
	result := make([]model.DeliveryTarget, 0, len(requests))
	for i, r := range requests {
		switch r.Namespace {
		case EffectNamespaceRelease, EffectNamespaceGitPush, EffectNamespaceCI, EffectNamespaceWebhook:
		default:
			return nil, fmt.Errorf("delivery_targets[%d] has unsupported namespace", i)
		}
		if r.Target == "" || len(r.Target) > 1024 || !utf8.ValidString(r.Target) || r.Target != strings.TrimSpace(r.Target) || strings.IndexFunc(r.Target, unicode.IsControl) >= 0 {
			return nil, fmt.Errorf("delivery_targets[%d] requires a nonempty, exact target up to 1024 bytes without control characters or surrounding whitespace", i)
		}
		if r.ExpectedInputSHA256 != "" && !isHex64(strings.ToLower(r.ExpectedInputSHA256)) {
			return nil, fmt.Errorf("delivery_targets[%d].expected_input_sha256 must be a 64-character hex digest", i)
		}
		id := deliveryTargetDigest(r.Target)
		for _, prev := range result {
			if prev.Namespace == r.Namespace && prev.TargetSHA256 == id {
				return nil, fmt.Errorf("delivery_targets[%d] duplicates an existing destination", i)
			}
		}
		result = append(result, model.DeliveryTarget{Namespace: r.Namespace, TargetSHA256: id, Required: r.Required == nil || *r.Required, ExpectedInputSHA256: strings.ToLower(r.ExpectedInputSHA256)})
	}
	return result, nil
}
