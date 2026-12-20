// Package provenance records independently verified Nexum task handoffs in a
// persistent Vestigium graph.
package provenance

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/vestigium"
)

const claimAuthor = "nectere/nexum"

// Keep the statement within Vestigium's 4096-byte limit at the Nexum
// maximum of 32 output slots. Each pin commits to both slot and digest.
// The signed task/claim hold the full dependency records.
type handoffEvidence struct {
	TaskID       string   `json:"task_id"`
	ResultHash   string   `json:"result_hash"`
	ProtocolID   string   `json:"protocol_id"`
	Head         string   `json:"head"`
	Generation   uint64   `json:"generation"`
	ArtifactPins []string `json:"artifact_pins"`
	InputsHash   string   `json:"inputs_hash"`
}

// Record verifies an accepted Nexum handoff against the caller's independently
// supplied task and result pins, then records it and its exact upstream pins.
// Repeated identical records are no-ops. Revised evidence propagates Vestigium
// invalidations; stale claims are never silently revalidated.
func Record(path string, h nex.TaskHandoffV3, taskID, resultHash string, now time.Time, ttl time.Duration) error {
	verified, _, err := nex.VerifyTaskHandoffV3(h, nex.TaskHandoffV3Pins{ExpectedTaskID: taskID, ExpectedResultHash: resultHash})
	if err != nil {
		return fmt.Errorf("provenance: verify Nexum handoff: %w", err)
	}
	return recordVerified(path, h, verified, taskID, resultHash, now, ttl)
}

func recordVerified(path string, h nex.TaskHandoffV3, verified nex.TaskResult, taskID, resultHash string, now time.Time, ttl time.Duration) error {
	if verified.Outcome != nex.TaskAccepted {
		return errors.New("provenance: only accepted handoffs can be recorded")
	}
	if now.IsZero() || ttl <= 0 {
		return errors.New("provenance: non-zero current time and positive ttl are required")
	}
	evidence := handoffEvidence{
		TaskID: taskID, ResultHash: resultHash, ProtocolID: h.Claim.ProtocolID,
		Head: verified.Head, Generation: verified.Lease.Generation,
	}
	for _, a := range verified.Artifacts {
		evidence.ArtifactPins = append(evidence.ArtifactPins, nex.Hash(a))
	}
	upstreams := append(slices.Clone(h.Task.Dependencies), h.Claim.ResolvedDependencies...)
	evidence.InputsHash = nex.Hash(upstreams)
	statement, err := json.Marshal(evidence)
	if err != nil {
		return fmt.Errorf("provenance: encode handoff evidence: %w", err)
	}
	currentID := claimID(taskID)
	return vestigium.Update(path, func(g *vestigium.Graph) error {
		if old, exists := g.Get(currentID); exists {
			sameEvidence := old.EvidenceSHA256 == resultHash && old.Statement == string(statement)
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
			if !slices.Equal(depList, deps) {
				updatedDeps := slices.Clone(deps)
				rev.Dependencies = &updatedDeps
			}
			_, err := g.Revise(rev, now)
			return err
		}
		_, err = g.Add(vestigium.ClaimInput{ID: currentID, Statement: string(statement), EvidenceSHA256: resultHash, Author: claimAuthor, Dependencies: deps, Confidence: 1, Expiry: expiry}, now)
		return err
	})
}

func claimID(taskID string) string {
	return "task-" + taskID
}
