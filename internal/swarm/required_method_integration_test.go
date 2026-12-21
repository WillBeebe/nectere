//go:build nexum_integration

package swarm

import (
	"bytes"
	"errors"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

// Run against a Nexum checkout with VerifyRequiredMethod (see docs/COOPERATION_CLI.md).
// Keep the wire names independent of the implementation in required_method.go.
func TestNexumRequiredMethods(t *testing.T) {
	for _, tc := range []struct {
		slot, domain string
		signed       func(*testing.T) methodFixture
	}{
		{"reproduction", "nectere/testis-speculum/v1", signedReproduction},
		{"aggregation", "nectere/concordia/v1", signedAggregation},
		{"counterexample", "nectere/instantia-gate/v1", signedInstantia},
	} {
		t.Run(tc.slot, func(t *testing.T) {
			f := tc.signed(t)
			verify := func(pins nex.TaskHandoffV3Pins, pin string, proof []byte) error {
				method := nex.Hash([2]string{tc.domain, pin})
				return nex.VerifyRequiredMethod(f.handoff, pins, nex.Hash(f.criteria), method, tc.slot, bytes.NewReader(proof))
			}
			noErr(t, verify(f.pins, f.policy, f.proof), "verify signed evidence")
			other := f.pins
			other.ExpectedAuthority = nex.Hash("another authority")
			if err := verify(other, f.policy, f.proof); err == nil {
				t.Fatal("accepted a handoff for another authority")
			}
			corrupt := bytes.Clone(f.proof)
			corrupt[0] ^= 1
			if err := verify(f.pins, f.policy, corrupt); !errors.Is(err, nex.ErrProtocolEvidence) {
				t.Fatalf("changed proof: %v", err)
			}
			if err := verify(f.pins, nex.Hash("another policy"), f.proof); !errors.Is(err, nex.ErrProtocolEvidence) {
				t.Fatalf("wrong policy: %v", err)
			}
		})
	}
}
