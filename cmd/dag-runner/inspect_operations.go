package main

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"

	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
)

type operationSummary struct {
	OperationID string   `json:"operation_id"`
	SwarmID     string   `json:"swarm_id"`
	Task        string   `json:"task,omitempty"`
	Kind        string   `json:"kind"`
	Phase       string   `json:"phase"`
	Stages      []string `json:"stages,omitempty"`
	Reason      string   `json:"reason,omitempty"`
}

// Inspection uses read-only stores and omits frames, credentials and payloads.
func inspectOperations(dir string, out io.Writer) error {
	info, err := os.Stat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return errors.New("expected a sidecar data directory")
	}
	if err := backend.Preflight(dir, state.ReaderCapabilities(), false); err != nil {
		return err
	}
	summaries := make([]operationSummary, 0)
	add := func(r state.OperationRecord) {
		summaries = append(summaries, operationSummary{r.OperationID, r.SwarmID, r.TaskName, r.Kind, r.Phase, r.CompletedStages, r.Reason})
	}
	if _, err := os.Stat(filepath.Join(dir, backend.OperationJournalDirectory)); err == nil {
		key, err := nexumledger.ReadVaultKey(filepath.Join(dir, "vault.key"))
		if err != nil {
			return err
		}
		r, err := backend.OpenOperationJournalReader(dir, key)
		if err != nil {
			return err
		}
		records, err := r.ListAll()
		if err != nil {
			return err
		}
		for _, rec := range records {
			add(rec)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	states, err := comlinkbridge.ReadFederationDurability(dir)
	if err != nil {
		return err
	}
	for _, s := range states {
		for _, r := range s.Operations {
			add(r.OperationRecord)
		}
	}
	return json.NewEncoder(out).Encode(summaries)
}
