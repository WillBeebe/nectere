// Package provenance records independently verified Nexum task handoffs in a
// persistent Vestigium graph.
package provenance

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/vestigium"
)

const (
	claimAuthor          = "nectere/nexum"
	MaxTaskNameBytes     = 128
	MaxStatementBytes    = 4096
	maxVerifyMethodBytes = 64
)

// HandoffEvidence is the canonical JSON payload stored in Vestigium
// Claim.Statement. Keep ArtifactPins uncompacted so upstream pin containment
// checks remain exact at the Nexum maximum of 32 output slots; TaskName is
// bounded to <= 128 UTF-8 bytes (~2784 B total < 4096 B). CapsuleSHA256 and
// VerificationMethod are stored natively on vestigium.Claim (0 statement bytes).
type HandoffEvidence struct {
	TaskID       string   `json:"task_id"`
	TaskName     string   `json:"task_name,omitempty"`
	ResultHash   string   `json:"result_hash"`
	ProtocolID   string   `json:"protocol_id"`
	Head         string   `json:"head"`
	Generation   uint64   `json:"generation"`
	ArtifactPins []string `json:"artifact_pins"`
	InputsHash   string   `json:"inputs_hash"`
}

// Keep internal alias for clarity across package files.
type handoffEvidence = HandoffEvidence

// RecordMeta supplies optional native Vestigium claim metadata and bounded task
// identity attached without bloating Claim.Statement.
type RecordMeta struct {
	TaskName           string
	CapsuleSHA256      string
	VerificationMethod string
	// SkipGraphRecord instructs ProjectWithMeta to emit the local report JSON
	// without writing a new task-<taskID> node to vestigium.json (used for
	// recheck rework tasks whose verified evidence revises the original claim
	// in place via Eventum apply.Applier.VerifyAndApply).
	SkipGraphRecord bool
}

// ClaimID returns the canonical Vestigium claim identifier for taskID.
func ClaimID(taskID string) string {
	return claimID(taskID)
}

// ParseHandoffEvidence decodes a recorded Claim.Statement JSON payload.
func ParseHandoffEvidence(statement string) (HandoffEvidence, error) {
	var ev HandoffEvidence
	if err := json.Unmarshal([]byte(statement), &ev); err != nil {
		return HandoffEvidence{}, fmt.Errorf("provenance: decode handoff evidence: %w", err)
	}
	return ev, nil
}

// BuildStatement encodes the canonical HandoffEvidence JSON for a verified
// Nexum handoff, preserving uncompacted ArtifactPins and bounding TaskName to
// MaxTaskNameBytes so the serialized statement stays within MaxStatementBytes.
func BuildStatement(h nex.TaskHandoffV3, verified nex.TaskResult, taskID, resultHash string, meta RecordMeta) (string, error) {
	normMeta, err := normalizeRecordMeta(meta)
	if err != nil {
		return "", err
	}
	raw, _, err := marshalHandoffEvidence(h, verified, taskID, resultHash, normMeta)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

// Record verifies an accepted Nexum handoff against the caller's independently
// supplied task and result pins, then records it and its exact upstream pins.
// Repeated identical records are no-ops. Revised evidence propagates Vestigium
// invalidations; stale claims are never silently revalidated.
func Record(path string, h nex.TaskHandoffV3, taskID, resultHash string, now time.Time, ttl time.Duration) error {
	return RecordWithMeta(path, h, taskID, resultHash, now, ttl, RecordMeta{})
}

// RecordWithMeta verifies and records an accepted Nexum handoff while populating
// native vestigium.Claim.{CapsuleSHA256,VerificationMethod} (0 statement bytes)
// and optional bounded TaskName (<= 128 UTF-8 bytes).
func RecordWithMeta(path string, h nex.TaskHandoffV3, taskID, resultHash string, now time.Time, ttl time.Duration, meta RecordMeta) error {
	normMeta, err := normalizeRecordMeta(meta)
	if err != nil {
		return err
	}
	verified, _, err := nex.VerifyTaskHandoffV3(h, nex.TaskHandoffV3Pins{ExpectedTaskID: taskID, ExpectedResultHash: resultHash})
	if err != nil {
		return fmt.Errorf("provenance: verify Nexum handoff: %w", err)
	}
	return recordVerified(path, h, verified, taskID, resultHash, now, ttl, normMeta)
}

func recordVerified(path string, h nex.TaskHandoffV3, verified nex.TaskResult, taskID, resultHash string, now time.Time, ttl time.Duration, meta RecordMeta) error {
	if verified.Outcome != nex.TaskAccepted {
		return errors.New("provenance: only accepted handoffs can be recorded")
	}
	if now.IsZero() || ttl <= 0 {
		return errors.New("provenance: non-zero current time and positive ttl are required")
	}
	normMeta, err := normalizeRecordMeta(meta)
	if err != nil {
		return err
	}
	statement, upstreams, err := marshalHandoffEvidence(h, verified, taskID, resultHash, normMeta)
	if err != nil {
		return err
	}
	currentID := claimID(taskID)
	return vestigium.Update(path, func(g *vestigium.Graph) error {
		if old, exists := g.Get(currentID); exists {
			sameEvidence := old.EvidenceSHA256 == resultHash &&
				old.Statement == string(statement) &&
				old.CapsuleSHA256 == normMeta.CapsuleSHA256 &&
				old.VerificationMethod == normMeta.VerificationMethod
			if sameEvidence {
				// Recovery is not a recheck. Never renew an expired claim on replay.
				return nil
			}
			if old.Stale {
				return fmt.Errorf("provenance: refusing to revise stale claim %q; upstream invalidation must remain", currentID)
			}
			var previous handoffEvidence
			if err := json.Unmarshal([]byte(old.Statement), &previous); err != nil {
				return fmt.Errorf("provenance: existing claim %q is invalid: %w", currentID, err)
			}
			if verified.Lease.Generation <= previous.Generation {
				return fmt.Errorf("provenance: refusing stale generation %d for task claim %q; latest is %d", verified.Lease.Generation, currentID, previous.Generation)
			}
		}
		deps := make([]string, 0, len(upstreams))
		stale, err := g.StaleAt(now)
		if err != nil {
			return err
		}
		staleIDs := make(map[string]bool, len(stale))
		for _, item := range stale {
			staleIDs[item.Claim.ID] = true
		}
		seen := map[string]bool{}
		for _, pin := range upstreams {
			if pin.Outcome != nex.TaskAccepted {
				return fmt.Errorf("provenance: dependency %q is not accepted", pin.Input)
			}
			depID := claimID(pin.TaskID)
			if !seen[depID] {
				deps = append(deps, depID)
				seen[depID] = true
			}
			up, ok := g.Get(depID)
			if !ok {
				return fmt.Errorf("provenance: upstream task %q is not recorded", pin.TaskID)
			}
			if staleIDs[depID] {
				return fmt.Errorf("provenance: upstream task %q is stale", pin.TaskID)
			}
			var recorded handoffEvidence
			if err := json.Unmarshal([]byte(up.Statement), &recorded); err != nil {
				return fmt.Errorf("provenance: upstream task %q has invalid provenance: %w", pin.TaskID, err)
			}
			if recorded.ResultHash != up.EvidenceSHA256 || recorded.TaskID != pin.TaskID || recorded.ProtocolID != pin.ProtocolID || recorded.Head != pin.Head || !slices.Contains(recorded.ArtifactPins, nex.Hash(nex.TaskArtifact{Slot: pin.Slot, Digest: pin.Digest})) {
				return fmt.Errorf("provenance: upstream pin for task %q slot %q does not match recorded evidence", pin.TaskID, pin.Slot)
			}
		}
		slices.Sort(deps)
		expiry := now.Add(ttl)
		if old, exists := g.Get(currentID); exists {
			depList := slices.Clone(old.Dependencies)
			slices.Sort(depList)
			statementText := string(statement)
			rev := vestigium.ClaimRevision{
				ID:             currentID,
				Statement:      &statementText,
				EvidenceSHA256: &resultHash,
				Expiry:         &expiry,
			}
			if normMeta.CapsuleSHA256 != "" || old.CapsuleSHA256 != "" {
				capSHA := normMeta.CapsuleSHA256
				rev.CapsuleSHA256 = &capSHA
			}
			if normMeta.VerificationMethod != "" || old.VerificationMethod != "" {
				method := normMeta.VerificationMethod
				rev.VerificationMethod = &method
			}
			if !slices.Equal(depList, deps) {
				updatedDeps := slices.Clone(deps)
				rev.Dependencies = &updatedDeps
			}
			_, err := g.Revise(rev, now)
			return err
		}
		_, err = g.Add(vestigium.ClaimInput{
			ID:                 currentID,
			Statement:          string(statement),
			EvidenceSHA256:     resultHash,
			Author:             claimAuthor,
			Dependencies:       deps,
			Confidence:         1,
			Expiry:             expiry,
			CapsuleSHA256:      normMeta.CapsuleSHA256,
			VerificationMethod: normMeta.VerificationMethod,
		}, now)
		return err
	})
}

func marshalHandoffEvidence(h nex.TaskHandoffV3, verified nex.TaskResult, taskID, resultHash string, normMeta RecordMeta) ([]byte, []nex.TaskDependency, error) {
	evidence := handoffEvidence{
		TaskID:     taskID,
		TaskName:   normMeta.TaskName,
		ResultHash: resultHash,
		ProtocolID: h.Claim.ProtocolID,
		Head:       verified.Head,
		Generation: verified.Lease.Generation,
	}
	for _, a := range verified.Artifacts {
		evidence.ArtifactPins = append(evidence.ArtifactPins, nex.Hash(a))
	}
	upstreams := append(slices.Clone(h.Task.Dependencies), h.Claim.ResolvedDependencies...)
	evidence.InputsHash = nex.Hash(upstreams)
	statement, err := json.Marshal(evidence)
	if err != nil {
		return nil, nil, fmt.Errorf("provenance: encode handoff evidence: %w", err)
	}
	if len(statement) > MaxStatementBytes {
		return nil, nil, fmt.Errorf("provenance: handoff evidence statement (%d bytes) exceeds Vestigium %d-byte limit", len(statement), MaxStatementBytes)
	}
	return statement, upstreams, nil
}

func normalizeRecordMeta(meta RecordMeta) (RecordMeta, error) {
	out := RecordMeta{
		TaskName:        boundUTF8SafeText(meta.TaskName, MaxTaskNameBytes),
		SkipGraphRecord: meta.SkipGraphRecord,
	}
	if rawCap := strings.TrimSpace(meta.CapsuleSHA256); rawCap != "" {
		normCap, err := vestigium.NormalizeSHA256(rawCap)
		if err != nil {
			return RecordMeta{}, fmt.Errorf("provenance: invalid capsule_sha256: %w", err)
		}
		out.CapsuleSHA256 = normCap
	}
	if rawMethod := strings.TrimSpace(meta.VerificationMethod); rawMethod != "" {
		normMethod, err := normalizeVerificationMethod(rawMethod)
		if err != nil {
			return RecordMeta{}, err
		}
		out.VerificationMethod = normMethod
	}
	return out, nil
}

func normalizeVerificationMethod(raw string) (string, error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if len(s) > maxVerifyMethodBytes {
		return "", fmt.Errorf("provenance: verification_method exceeds %d bytes", maxVerifyMethodBytes)
	}
	if !utf8.ValidString(s) {
		return "", errors.New("provenance: verification_method must be valid UTF-8")
	}
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return "", errors.New("provenance: verification_method must not contain control characters")
		}
	}
	return s, nil
}

func boundUTF8SafeText(raw string, maxBytes int) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || maxBytes <= 0 {
		return ""
	}
	var b strings.Builder
	b.Grow(min(len(trimmed), maxBytes))
	for _, r := range trimmed {
		if r < 0x20 || r == 0x7f {
			continue
		}
		sz := utf8.RuneLen(r)
		if sz < 0 || b.Len()+sz > maxBytes {
			break
		}
		b.WriteRune(r)
	}
	return strings.TrimSpace(b.String())
}

// ExtractArtifactMeta inspects verified Speculum/reproduction/verify_receipt
// artifacts via lookup to extract native CapsuleSHA256 and VerificationMethod
// metadata without failing when optional slots are absent or unreadable.
func ExtractArtifactMeta(artifacts []nex.TaskArtifact, lookup func(digest string) ([]byte, error)) RecordMeta {
	if lookup == nil || len(artifacts) == 0 {
		return RecordMeta{}
	}
	bySlot := make(map[string]string, len(artifacts))
	for _, a := range artifacts {
		if a.Slot != "" && a.Digest != "" {
			bySlot[a.Slot] = a.Digest
		}
	}
	var out RecordMeta
	for _, slot := range []string{"speculum_quorum", "reproduction", "verify_receipt"} {
		dig, ok := bySlot[slot]
		if !ok {
			continue
		}
		raw, err := lookup(dig)
		if err != nil || len(raw) == 0 {
			continue
		}
		var doc struct {
			CapsuleSHA256      string `json:"capsule_sha256"`
			SpeculumDigest     string `json:"speculum_digest"`
			VerificationMethod string `json:"verification_method"`
			Method             string `json:"method"`
			SpeculumVerdict    string `json:"speculum_verdict"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			continue
		}
		if out.CapsuleSHA256 == "" {
			cand := strings.TrimSpace(doc.CapsuleSHA256)
			if cand == "" {
				cand = strings.TrimSpace(doc.SpeculumDigest)
			}
			if normCap, err := vestigium.NormalizeSHA256(cand); err == nil {
				out.CapsuleSHA256 = normCap
			}
		}
		if out.VerificationMethod == "" {
			cand := strings.TrimSpace(doc.VerificationMethod)
			if cand == "" {
				cand = strings.TrimSpace(doc.Method)
			}
			if cand == "" && strings.TrimSpace(doc.SpeculumVerdict) != "" {
				cand = "provenance"
			}
			if normMethod, err := normalizeVerificationMethod(cand); err == nil && normMethod != "" {
				out.VerificationMethod = normMethod
			}
		}
		if out.CapsuleSHA256 != "" && out.VerificationMethod != "" {
			break
		}
	}
	return out
}

func dirArtifactLookup(artifactsDir string) func(digest string) ([]byte, error) {
	return func(digest string) ([]byte, error) {
		norm, err := vestigium.NormalizeSHA256(digest)
		if err != nil {
			return nil, err
		}
		raw, err := os.ReadFile(filepath.Join(artifactsDir, norm))
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(raw)
		if hex.EncodeToString(sum[:]) != norm {
			return nil, fmt.Errorf("provenance: artifact %s failed SHA-256 integrity check", norm)
		}
		return raw, nil
	}
}

func claimID(taskID string) string {
	return "task-" + taskID
}
