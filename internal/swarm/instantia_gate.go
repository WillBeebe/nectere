package swarm

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/speculum/regression"
)

// counterexampleMethodDomain is the signed binding for the counterexample
// required method. Keeping this constant preserves historical taskAcceptanceHash
// and signed Nexum handoff verification across the speculum/regression cutover.
const counterexampleMethodDomain = "nectere/instantia-gate/v1"

// counterexampleProvider is the narrow internal seam behind the counterexample
// required method. It resolves an operator-installed regression.Runner for a
// verified behavioral plan; no proof or claim supplies executable code or paths.
type counterexampleProvider interface {
	regression.PlanResolver
	methodDomain() string
}

var (
	counterexampleResolverMu     sync.RWMutex
	activeCounterexampleResolver regression.PlanResolver

	errNoCounterexampleProvider = errors.New("counterexample: no regression plan resolver configured")
	errCounterexamplePin        = errors.New("counterexample: required method needs a lowercase SHA-256 claim digest")
)

// SetCounterexampleResolver installs the operator-provided regression.PlanResolver
// used by defaultCounterexampleProvider and returns the previously installed
// resolver. Passing nil disables local counterexample verification fail-closed.
func SetCounterexampleResolver(r regression.PlanResolver) regression.PlanResolver {
	counterexampleResolverMu.Lock()
	defer counterexampleResolverMu.Unlock()
	prev := activeCounterexampleResolver
	activeCounterexampleResolver = r
	return prev
}

type resolverCounterexampleProvider struct {
	resolver regression.PlanResolver
}

func (resolverCounterexampleProvider) methodDomain() string { return counterexampleMethodDomain }

func (p resolverCounterexampleProvider) ResolvePlan(plan regression.Plan) (regression.Runner, error) {
	if p.resolver == nil {
		return regression.Runner{}, errNoCounterexampleProvider
	}
	return p.resolver.ResolvePlan(plan)
}

// defaultCounterexampleProvider returns a non-nil provider bound to the
// counterexample method domain. Verification fails closed unless an operator
// has installed a regression.PlanResolver.
func defaultCounterexampleProvider() counterexampleProvider {
	counterexampleResolverMu.RLock()
	r := activeCounterexampleResolver
	counterexampleResolverMu.RUnlock()
	return resolverCounterexampleProvider{resolver: r}
}

// counterexampleMethodHash returns the signed method hash, or "" when the
// provider is unavailable so callers comparing it fail closed.
func counterexampleMethodHash(p counterexampleProvider, pin string) string {
	if p == nil || p.methodDomain() == "" {
		return ""
	}
	return nex.Hash([2]string{p.methodDomain(), pin})
}

// verifyCounterexample derives the only successful result from signed evidence
// using the currently installed counterexampleProvider.
func verifyCounterexample(proof []byte, pin string) ([]byte, error) {
	return verifyCounterexampleWith(defaultCounterexampleProvider(), proof, pin)
}

// verifyCounterexampleWith decodes canonical instantia/claim/v1 evidence, checks
// the coordinator's pin and signed observations before resolving a local runner,
// recomputes all cases locally via speculum/regression, and blocks completion
// unless the verdict is regression.Survived.
func verifyCounterexampleWith(p counterexampleProvider, proof []byte, pin string) ([]byte, error) {
	if p == nil || p.methodDomain() == "" {
		return nil, errNoCounterexampleProvider
	}
	if !isHex64(pin) {
		return nil, errCounterexamplePin
	}
	evidence, err := regression.Decode[regression.Evidence](proof)
	if err != nil {
		return nil, err
	}
	result, err := regression.VerifyWithResolver(evidence, pin, p)
	if err != nil {
		return nil, err
	}
	if result.Verdict != regression.Survived {
		return nil, fmt.Errorf("Instantia gate blocked completion (%s)", result.Verdict)
	}
	return json.Marshal(result)
}
