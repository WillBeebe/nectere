package swarm

import (
	"bytes"
	"errors"

	"github.com/WillBeebe/nectere/v2/internal/aggregation"
	"github.com/WillBeebe/nexum/v3/nex"
)

// concordiaMethodDomain is the signed binding for the built-in aggregation
// method. Changing it changes every method and acceptance hash for pinned
// aggregation tasks, so it is part of the wire contract.
const concordiaMethodDomain = "nectere/concordia/v1"

// aggregationProvider is the narrow internal seam behind the aggregation
// required method. It only derives bytes; assignment authority, signing,
// leases, artifact storage, protocol verification and settlement stay in
// the caller. The methods are unexported so only this package can supply an
// implementation, and the provider is selected per task by taskMethod rather
// than through any package-level mutable hook.
type aggregationProvider interface {
	// methodDomain returns the domain bound into the signed method hash.
	methodDomain() string
	// verify returns the exact primary output derived from proof under the
	// approved policy digest. It must return an error unless the proof is
	// valid for that digest and meets the policy threshold.
	verify(proof []byte, policySHA256 string) ([]byte, error)
}

// concordiaProvider wraps the built-in in-process Concordia verifier. It runs
// no external code and reads nothing outside the submitted proof bytes.
type concordiaProvider struct{}

func (concordiaProvider) methodDomain() string { return concordiaMethodDomain }

func (concordiaProvider) verify(proof []byte, policySHA256 string) ([]byte, error) {
	return aggregation.Verified(proof, policySHA256)
}

// builtinAggregationProvider returns the only provider eligible for pinned
// aggregation tasks. It is a function, not a variable, so it cannot be swapped.
func builtinAggregationProvider() aggregationProvider { return concordiaProvider{} }

var (
	errNoAggregationProvider = errors.New("aggregation: no verified provider for required method")
	errAggregationPolicy     = errors.New("aggregation: required method needs a lowercase SHA-256 policy digest")
	errAggregationProof      = errors.New("aggregation: missing proof")
	errAggregationEmpty      = errors.New("aggregation: provider returned no output")
)

// aggregationMethodHash returns the signed method hash, or "" when the
// provider is unavailable so that callers comparing it fail closed.
func aggregationMethodHash(p aggregationProvider, pin string) string {
	if p == nil || p.methodDomain() == "" {
		return ""
	}
	return nex.Hash([2]string{p.methodDomain(), pin})
}

// verifyAggregation derives the primary output for proof, failing closed on a
// nil provider, malformed policy digest, empty proof or empty result.
func verifyAggregation(p aggregationProvider, proof []byte, pin string) ([]byte, error) {
	if p == nil || p.methodDomain() == "" {
		return nil, errNoAggregationProvider
	}
	if !isHex64(pin) {
		return nil, errAggregationPolicy
	}
	if len(proof) == 0 {
		return nil, errAggregationProof
	}
	out, err := p.verify(proof, pin)
	if err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, errAggregationEmpty
	}
	return out, nil
}

// checkAggregationAcceptance re-derives the output from the reviewed proof and
// requires it to equal the stored task output byte for byte. The stored
// output is read only after the proof verifies, matching the original order.
func checkAggregationAcceptance(p aggregationProvider, proof []byte, pin string, readOutput func() ([]byte, error)) error {
	expected, err := verifyAggregation(p, proof, pin)
	if err != nil {
		return err
	}
	if readOutput == nil {
		return errors.New("aggregation: missing task output")
	}
	actual, err := readOutput()
	if err != nil {
		return err
	}
	if !bytes.Equal(actual, expected) {
		return errors.New("task output does not match verified aggregate")
	}
	return nil
}
