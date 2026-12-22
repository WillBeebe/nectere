package modeltaper

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
	"github.com/WillBeebe/nexum/v3/nex"
)

// EvidenceDomain domain-separates signed taper outcome receipts from all other
// Nexum signatures.
const EvidenceDomain = "nectere/model-taper/outcome/v1"

// ObservationKind identifies the semantic role of an Observation record.
const (
	ObservationKindTaskOutcome = "task_outcome"
	ObservationKindSwitch      = "switch"
	ObservationKindKV          = "kv_observed"

	// SwitchKind classifies individual model or thinking-effort transitions.
	SwitchKindColdStartUpgrade   = "cold_start_upgrade"
	SwitchKindColdStartDowngrade = "cold_start_downgrade"
	SwitchKindColdStartUnknown   = "cold_start_unknown"
	SwitchKindMidTaskEscalate    = "mid_task_escalate"
	SwitchKindMidTaskSingleJump  = "mid_task_single_jump"
	SwitchKindMidTaskStep        = "mid_task_step"
	SwitchKindMidTaskUnknown     = "mid_task_unknown"
)

// Observation is a sanitized projection of a settled taper trial, switch event,
// or observed KV-cache transition. Prompts, answers, file paths, task titles, and
// internal account identities are never retained.
// Pointer-containing fields precede the scalar tail.
type Observation struct {
	CachePreserved   *bool   `json:"cache_preserved,omitempty"`
	Head             string  `json:"head"`
	Profile          string  `json:"profile"`
	Revision         string  `json:"revision"`
	ObservationKind  string  `json:"observation_kind,omitempty"`
	SwitchKind       string  `json:"switch_kind,omitempty"`
	Action           string  `json:"action"`
	Pair             string  `json:"pair,omitempty"`
	Outcome          string  `json:"outcome"`
	State            State   `json:"state"`
	CostUSD          float64 `json:"cost_usd,omitempty"`
	SavedUSD         float64 `json:"saved_usd,omitempty"`
	ContextTokens    int64   `json:"context_tokens,omitempty"`
	IdleSec          int64   `json:"idle_sec,omitempty"`
	ObservedAtUnixMs int64   `json:"observed_at_unix_ms,omitempty"`
	Generation       uint64  `json:"generation"`
	RemainingCalls   int     `json:"remaining_calls,omitempty"`
	EscalationCount  int     `json:"escalation_count,omitempty"`
	DissentCount     int     `json:"dissent_count,omitempty"`
	Accepted         bool    `json:"accepted"`
	Gen1Accepted     bool    `json:"gen1_accepted"`
	Completed        bool    `json:"completed"`
	CostValid        bool    `json:"cost_valid,omitempty"`
	SavingsValid     bool    `json:"savings_valid,omitempty"`
}

// Evidence binds an Observation to a coordinator or daemon Nexum signature.
type Evidence struct {
	Author    nex.Public  `json:"author"`
	Record    Observation `json:"record"`
	Signature []byte      `json:"signature"`
}

// Signer signs a domain-separated payload (implemented by swarm memberSigner).
type Signer interface {
	SignDomain(string, any) ([]byte, error)
}

// Verify checks structural validity and the Nexum Ed25519 signature.
func (e Evidence) Verify() error {
	r := e.Record
	if r.Head == "" || !policy.ValidID(r.Profile) || len(r.Revision) != 64 {
		return fmt.Errorf("invalid taper observation header")
	}
	switch r.ObservationKind {
	case "", ObservationKindTaskOutcome, ObservationKindSwitch, ObservationKindKV:
	default:
		return fmt.Errorf("invalid taper observation kind %q", r.ObservationKind)
	}
	if !validObservationState(r) {
		return fmt.Errorf("invalid taper observation state")
	}
	if r.Pair != "" && !policy.ValidPair(r.Pair) {
		return fmt.Errorf("invalid taper observation pair %q", r.Pair)
	}
	switch r.Action {
	case policy.ActionStep, policy.ActionSingleJump, policy.ActionPreserveKV, policy.ActionEscalate, policy.ActionKeep, "kv_probe":
	default:
		return fmt.Errorf("invalid taper observation action %q", r.Action)
	}
	switch r.Outcome {
	case "accept", "reject", "incomplete", "breach", "kv_observed":
	default:
		return fmt.Errorf("invalid taper observation outcome %q", r.Outcome)
	}
	return nex.Verify(e.Author, EvidenceDomain, r, e.Signature)
}

func validObservationState(r Observation) bool {
	if r.State.Valid() {
		return true
	}
	if r.ObservationKind != ObservationKindSwitch || r.State.Direction != "unknown" {
		return false
	}
	return slicesContains(policy.Categories, r.State.Category) &&
		slicesContains(policy.ContextBins, r.State.ContextBin) &&
		slicesContains(policy.CacheStates, r.State.CacheState) &&
		slicesContains(policy.RemainingBins, r.State.RemainingBin)
}

func slicesContains(vals []string, want string) bool {
	for _, v := range vals {
		if v == want {
			return true
		}
	}
	return false
}

// Record writes one immutable, signed receipt under <root>/model-tapers/.
func Record(root string, r Observation, author nex.Public, sign Signer) error {
	sig, err := sign.SignDomain(EvidenceDomain, r)
	if err != nil {
		return err
	}
	e := Evidence{Author: author, Record: r, Signature: sig}
	if err = e.Verify(); err != nil {
		return err
	}
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	if len(data) > 16384 {
		return fmt.Errorf("oversized taper observation")
	}
	dir := filepath.Join(root, "model-tapers")
	if err = os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	file := filepath.Join(dir, policy.Digest(r.Head)+".taper.json")
	tmp, err := os.CreateTemp(dir, ".pending-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(data)
	ce := tmp.Close()
	if err != nil {
		return err
	}
	if ce != nil {
		return ce
	}
	if err = os.Link(tmp.Name(), file); os.IsExist(err) {
		prev, readErr := os.ReadFile(file)
		if readErr != nil {
			return readErr
		}
		var saved Evidence
		if json.Unmarshal(prev, &saved) == nil && saved.Author.ID() == author.ID() && saved.Record.Head == r.Head && saved.Verify() == nil {
			return nil
		}
		return fmt.Errorf("conflicting existing taper observation for %s", r.Head)
	}
	return err
}

// WalkEvidence walks `*.taper.json` receipts under root, verifies signatures,
// enforces an optional trusted-author pin (empty permits local-operator files),
// deduplicates identical heads, and fails on conflicting records.
func WalkEvidence(root, pin string, visit func(Observation) error) error {
	seen := make(map[string]string)
	if _, err := os.Stat(root); os.IsNotExist(err) {
		return nil
	}
	return filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), ".taper.json") || !d.Type().IsRegular() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if info.Size() > 16384 {
			return fmt.Errorf("%s: oversized taper evidence", p)
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		var e Evidence
		if err := json.Unmarshal(data, &e); err != nil {
			return fmt.Errorf("%s: %w", p, err)
		}
		if err := e.Verify(); err != nil {
			return fmt.Errorf("%s: %w", p, err)
		}
		if pin != "" && e.Author.ID() != pin {
			return fmt.Errorf("%s: unexpected signer identity", p)
		}
		digest := nex.Hash(e)
		if prev, ok := seen[e.Record.Head]; ok {
			if prev != digest {
				return fmt.Errorf("%s: conflicting taper observation", p)
			}
			return nil
		}
		seen[e.Record.Head] = digest
		return visit(e.Record)
	})
}
