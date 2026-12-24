package provenance

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

// Project derives local, repairable views from a finalized attempt. Projection
// failures must never cause the caller to submit the signed settlement again.
// Neither a report nor a graph entry authorizes a subsequent operation.
// The return value covers the signed handoff alone. It does not attest to
// artifact availability or successful projection to the local graph.
func Project(dir string, h nex.TaskHandoffV3, taskID, resultHash string, now time.Time) bool {
	return ProjectWithMeta(dir, h, taskID, resultHash, now, RecordMeta{})
}

// ProjectWithMeta derives local, repairable views from a finalized attempt with
// optional native Vestigium Claim metadata (CapsuleSHA256, VerificationMethod,
// bounded TaskName) and in-place recheck skip semantics (SkipGraphRecord).
func ProjectWithMeta(dir string, h nex.TaskHandoffV3, taskID, resultHash string, now time.Time, meta RecordMeta) bool {
	if dir == "" {
		return false
	}
	result := h.Result
	status, summary := "attention", fmt.Sprintf("Task %s ended as %s.", taskID, result.Outcome)
	graphState := "not_applicable"
	verified, _, err := nex.VerifyTaskHandoffV3(h, nex.TaskHandoffV3Pins{ExpectedTaskID: taskID, ExpectedResultHash: resultHash})
	handoffVerified := err == nil

	effectiveMeta := meta
	if err != nil {
		status, summary = "error", "Handoff verification failed."
	} else if result.Outcome == nex.TaskAccepted {
		if effectiveMeta.CapsuleSHA256 == "" || effectiveMeta.VerificationMethod == "" {
			extracted := ExtractArtifactMeta(verified.Artifacts, dirArtifactLookup(filepath.Join(dir, "artifacts")))
			if effectiveMeta.CapsuleSHA256 == "" {
				effectiveMeta.CapsuleSHA256 = extracted.CapsuleSHA256
			}
			if effectiveMeta.VerificationMethod == "" {
				effectiveMeta.VerificationMethod = extracted.VerificationMethod
			}
		}
		if effectiveMeta.SkipGraphRecord {
			status, graphState = "ok", "deferred_in_place_recheck"
		} else {
			ttl := 24 * time.Hour
			if configured := os.Getenv("NECTERE_EVIDENCE_TTL"); configured != "" {
				ttl, err = time.ParseDuration(configured)
			}
			if err == nil {
				err = recordVerified(filepath.Join(dir, "vestigium.json"), h, verified, taskID, resultHash, now, ttl, effectiveMeta)
			}
			if err == nil {
				status, graphState = "ok", "recorded"
			} else {
				graphState = "unrecorded"
				summary += " Vestigium could not record the handoff."
			}
		}
	}
	if err != nil {
		log.Printf("cooperation: project task %s: %v", taskID, err)
	}
	// Exclude prompts, response text, signatures, peer addresses and paths.
	// Legatus groups by project. Distinct finalized attempts must coexist
	// without being classified as conflicting reports for one project.
	reportID := nex.Hash(result)
	resultMap := map[string]any{
		"task_id": taskID, "result_hash": resultHash, "protocol_id": result.Lease.ProtocolID,
		"generation": result.Lease.Generation, "outcome": result.Outcome,
		"artifacts": result.Artifacts, "head": result.Head, "observed_at": now.UTC(),
		"vestigium": graphState, "handoff_verified": handoffVerified,
	}
	if effectiveMeta.CapsuleSHA256 != "" {
		resultMap["capsule_sha256"] = effectiveMeta.CapsuleSHA256
	}
	if effectiveMeta.VerificationMethod != "" {
		resultMap["verification_method"] = effectiveMeta.VerificationMethod
	}
	report := map[string]any{
		"schema": "agent-report/v1", "project": "nectere/" + reportID, "status": status, "summary": summary,
		"result": resultMap,
	}
	data, err := json.Marshal(report)
	if err == nil {
		err = publishReport(filepath.Join(dir, "reports"), reportID, data)
	}
	if err != nil {
		log.Printf("cooperation: report task %s: %v", taskID, err)
	}
	return handoffVerified
}

func publishReport(dir, hash string, data []byte) error {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".report-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(append(data, '\n'))
	if closeErr := f.Close(); err != nil {
		return err
	} else if closeErr != nil {
		return closeErr
	}
	return os.Rename(f.Name(), filepath.Join(dir, hash+".json"))
}
