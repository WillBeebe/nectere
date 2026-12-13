package swarm

import (
	"errors"
	"fmt"
	"os"
	"strings"
)

// EnvOpenAIZDRAttested is the environment variable that attests commercial OpenAI
// models (gpt-6.*, gpt-5*, gpt-4*, o1/o3/o4, codex-*) are covered by an active OpenAI
// Zero Data Retention agreement. Only the exact value "1" satisfies the policy.
const EnvOpenAIZDRAttested = "NECTERE_OPENAI_ZDR_ATTESTED"

// ErrVertexMaaSZDRPolicy is returned when a model or policy fails fail-closed
// Vertex MaaS Zero Data Retention validation.
var ErrVertexMaaSZDRPolicy = errors.New("vertex maas zdr policy denied")

// VertexMaaSPolicy specifies the inputs evaluated by ValidateVertexMaaSPolicy.
type VertexMaaSPolicy struct {
	// Model validates a single model identifier when Models is empty.
	Model string
	// Models validates a list of model identifiers; all entries must pass.
	Models []string
	// OpenAIZDRAttested explicitly attests an active OpenAI ZDR agreement for
	// commercial OpenAI models (equivalent to NECTERE_OPENAI_ZDR_ATTESTED=1).
	OpenAIZDRAttested bool
	// LookupEnv optionally overrides os.LookupEnv when checking NECTERE_OPENAI_ZDR_ATTESTED.
	LookupEnv func(string) (string, bool)
}

// IsOpenAIZDRAttested reports whether OpenAI ZDR attestation is active via
// policy.OpenAIZDRAttested or NECTERE_OPENAI_ZDR_ATTESTED=1.
func IsOpenAIZDRAttested(policy VertexMaaSPolicy) bool {
	if policy.OpenAIZDRAttested {
		return true
	}
	lookup := policy.LookupEnv
	if lookup == nil {
		lookup = os.LookupEnv
	}
	val, ok := lookup(EnvOpenAIZDRAttested)
	return ok && strings.TrimSpace(val) == "1"
}

// ValidateVertexMaaSPolicy enforces fail-closed Zero Data Retention (ZDR) routing policy
// for Vertex MaaS and federated model targets:
//   - Commercial OpenAI models (gpt-6.*, gpt-5*, gpt-4*, gpt-3*, o1/o3/o4, codex-*) are
//     blocked unless OpenAIZDRAttested is true or NECTERE_OPENAI_ZDR_ATTESTED=1.
//   - Open-weight gpt-oss-* models, xai/grok-* / grok-* models, Google Gemini models,
//     and Anthropic Claude models are allowed without OpenAI ZDR attestation.
//   - Empty, malformed, provider-spoofed, or unrecognized models fail closed.
func ValidateVertexMaaSPolicy(policy VertexMaaSPolicy) error {
	var models []string
	if len(policy.Models) > 0 {
		models = make([]string, 0, len(policy.Models)+1)
		if strings.TrimSpace(policy.Model) != "" {
			models = append(models, policy.Model)
		}
		models = append(models, policy.Models...)
	} else {
		models = []string{policy.Model}
	}

	attested := IsOpenAIZDRAttested(policy)
	for _, raw := range models {
		if err := validateVertexMaaSSingleModel(raw, attested); err != nil {
			return err
		}
	}
	return nil
}

func splitVertexMaaSModel(raw string) (providerPrefix, cleanSlug string, ok bool) {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	if trimmed == "" || strings.Contains(trimmed, "..") || strings.ContainsAny(trimmed, " \t\r\n") {
		return "", "", false
	}
	slug := trimmed
	if idx := strings.LastIndexByte(trimmed, '/'); idx >= 0 {
		providerPrefix = strings.TrimSpace(trimmed[:idx])
		slug = strings.TrimSpace(trimmed[idx+1:])
		if providerPrefix == "" || slug == "" {
			return "", "", false
		}
	}
	if i := strings.IndexByte(slug, '@'); i >= 0 {
		slug = strings.TrimSpace(slug[:i])
	}
	if i := strings.IndexByte(slug, ':'); i >= 0 {
		slug = strings.TrimSpace(slug[:i])
	}
	slug = normalizeCodexModelSlug(slug)
	if slug == "" {
		return "", "", false
	}
	return providerPrefix, slug, true
}

func isVertexProviderCompatible(prefix string, allowedVendors ...string) bool {
	if prefix == "" {
		return true
	}
	segs := strings.Split(prefix, "/")
	allowedSet := make(map[string]bool, len(allowedVendors)+3)
	allowedSet["vertexai"] = true
	allowedSet["publishers"] = true
	allowedSet["models"] = true
	for _, v := range allowedVendors {
		allowedSet[v] = true
	}
	sawVendor := false
	for _, seg := range segs {
		if seg == "" || !allowedSet[seg] {
			return false
		}
		for _, v := range allowedVendors {
			if seg == v {
				sawVendor = true
			}
		}
	}
	// Reject bare generic prefixes like "publishers/models/foo" without a matching vendor or vertexai segment.
	return sawVendor || prefix == "vertexai"
}

func isGPTOSSSlug(slug string) bool {
	return slug == "gpt-oss" || (strings.HasPrefix(slug, "gpt-oss-") && len(slug) > len("gpt-oss-"))
}

func isCommercialOpenAISlug(slug string) bool {
	for _, pfx := range []string{"gpt-6", "gpt-5", "gpt-4", "gpt-3", "codex-"} {
		if strings.HasPrefix(slug, pfx) {
			return true
		}
	}
	for _, exact := range []string{"codex", "o1", "o3", "o4"} {
		if slug == exact || strings.HasPrefix(slug, exact+"-") {
			return true
		}
	}
	tok := tokenizeModelText(slug)
	return tok["gpt"] && !isGPTOSSSlug(slug)
}

func validateVertexMaaSSingleModel(raw string, openAIZDRAttested bool) error {
	prefix, slug, ok := splitVertexMaaSModel(raw)
	if !ok {
		return fmt.Errorf("%w: invalid or empty model identifier %q", ErrVertexMaaSZDRPolicy, raw)
	}

	// Evaluate commercial OpenAI models before generic vendor allowlists so spoofed
	// paths like "xai/gpt-6.3-astra" or "gpt-5-oss" cannot bypass ZDR controls.
	if isCommercialOpenAISlug(slug) {
		if !isVertexProviderCompatible(prefix, "openai") {
			return fmt.Errorf("%w: mismatched provider prefix %q for OpenAI model %q", ErrVertexMaaSZDRPolicy, prefix, raw)
		}
		if !openAIZDRAttested {
			return fmt.Errorf("%w: model %q requires OpenAI ZDR attestation (%s=1 or OpenAIZDRAttested=true)", ErrVertexMaaSZDRPolicy, raw, EnvOpenAIZDRAttested)
		}
		return nil
	}

	switch {
	case isGPTOSSSlug(slug):
		if !isVertexProviderCompatible(prefix, "openai") {
			return fmt.Errorf("%w: mismatched provider prefix %q for gpt-oss model %q", ErrVertexMaaSZDRPolicy, prefix, raw)
		}
		return nil
	case slug == "grok" || (strings.HasPrefix(slug, "grok-") && len(slug) > len("grok-")):
		if !isVertexProviderCompatible(prefix, "xai") {
			return fmt.Errorf("%w: mismatched provider prefix %q for xAI/Grok model %q", ErrVertexMaaSZDRPolicy, prefix, raw)
		}
		return nil
	case slug == "gemini" || (strings.HasPrefix(slug, "gemini-") && len(slug) > len("gemini-")):
		if !isVertexProviderCompatible(prefix, "google") {
			return fmt.Errorf("%w: mismatched provider prefix %q for Google model %q", ErrVertexMaaSZDRPolicy, prefix, raw)
		}
		return nil
	case slug == "claude" || (strings.HasPrefix(slug, "claude-") && len(slug) > len("claude-")):
		if !isVertexProviderCompatible(prefix, "anthropic") {
			return fmt.Errorf("%w: mismatched provider prefix %q for Anthropic model %q", ErrVertexMaaSZDRPolicy, prefix, raw)
		}
		return nil
	default:
		return fmt.Errorf("%w: unrecognized or unapproved model %q", ErrVertexMaaSZDRPolicy, raw)
	}
}
