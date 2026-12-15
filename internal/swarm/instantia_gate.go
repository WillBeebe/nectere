package swarm

import (
	"encoding/json"
	"fmt"

	"github.com/WillBeebe/instantia"
	"github.com/WillBeebe/instantia/calendar"
)

// verifyCounterexample derives the only successful result from signed evidence.
// Check the coordinator's pin before resolving a plan, since resolution may
// regenerate a seeded exploration. No proof supplies code or a command.
func verifyCounterexample(proof []byte, pin string) ([]byte, error) {
	evidence, err := instantia.Decode[instantia.Evidence](proof)
	if err != nil {
		return nil, err
	}
	claim := evidence.Challenge.Claim
	if err := claim.Check(pin, claim.Terms.Plan); err != nil {
		return nil, err
	}
	runner, err := calendar.ResolvePlan(claim.Terms.Plan)
	if err != nil {
		return nil, err
	}
	result, err := instantia.Verify(evidence, pin, runner)
	if err != nil {
		return nil, err
	}
	if result.Verdict != instantia.Survived {
		return nil, fmt.Errorf("Instantia gate blocked completion (%s)", result.Verdict)
	}
	return json.Marshal(result)
}
