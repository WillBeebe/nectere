// Package accordaction defines the public preimage of a signed external effect.
package accordaction

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/WillBeebe/nexum/v3/nex"
)

// ExternalBinding commits to the destination, swarm and complete MCP payload.
// Issuers use the same representation as verifiers before collecting votes.
func ExternalBinding(swarm, destination, target string, parameters map[string]any) nex.OptionBinding {
	action := struct{ Domain, Swarm, Kind, Destination, Target string }{
		"nectere/accord-external-effect/v1", swarm, "external_effect", destination, target,
	}
	if len(parameters) == 0 {
		parameters = nil
	}
	return nex.OptionBinding{Kind: nex.BindingDisposition, Disposition: "continue", ActionHash: nex.Hash(action), ParametersHash: nex.Hash(parameters)}
}

func Verify(binding *nex.OptionBinding, swarm, namespace, action, target string, payload json.RawMessage) error {
	if binding == nil || swarm == "" || namespace == "" || namespace != action || strings.TrimSpace(target) != target {
		return fmt.Errorf("unsupported Accord effect binding")
	}
	var params map[string]any
	if len(payload) > 0 {
		if err := json.Unmarshal(payload, &params); err != nil {
			return fmt.Errorf("Accord parameters: %w", err)
		}
	}
	want := ExternalBinding(swarm, namespace, target, params)
	if binding.Kind != want.Kind || binding.Disposition != want.Disposition || binding.ActionHash != want.ActionHash || binding.ParametersHash != want.ParametersHash {
		return fmt.Errorf("external action or parameters differ from the signed winning binding")
	}
	return nil
}
