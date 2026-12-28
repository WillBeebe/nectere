package swarm

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// --- Manager-Owned Durable Action Idempotency Ledger (SQLite WAL) ---

const managerActionLedgerSchema = `
CREATE TABLE IF NOT EXISTS manager_action_executions (
	swarm_id      TEXT NOT NULL,
	decision_id   TEXT NOT NULL,
	action_id     TEXT NOT NULL,
	action_kind   TEXT NOT NULL,
	status        TEXT NOT NULL,
	plan_json     TEXT NOT NULL DEFAULT '{}',
	result_json   TEXT NOT NULL DEFAULT '',
	updated_at_ns INTEGER NOT NULL,
	PRIMARY KEY (swarm_id, decision_id, action_id)
);
`

const (
	ledgerStatusInFlight = "in_flight"
	ledgerStatusSettled  = "settled"
)

// actionExecPlan captures the deterministic planned Manager mutations persisted
// BEFORE crossing the Manager visibility point so LookupActionResult can
// prove whether an interrupted execution became visible on liveSwarm state.
type actionExecPlan struct {
	SpawnBaseName         string   `json:"spawn_base_name,omitempty"`
	SpawnNames            []string `json:"spawn_names,omitempty"`
	SpawnRole             string   `json:"spawn_role,omitempty"`
	ClaimTasks            []string `json:"claim_tasks,omitempty"`
	WakeMembers           []string `json:"wake_members,omitempty"`
	ReviewTasks           []string `json:"review_tasks,omitempty"`
	SplitParent           string   `json:"split_parent,omitempty"`
	SplitChildren         []string `json:"split_children,omitempty"`
	SplitJoinTask         string   `json:"split_join_task,omitempty"`
	SwitchMember          string   `json:"switch_member,omitempty"`
	SwitchTarget          string   `json:"switch_target,omitempty"`
	RetireMember          string   `json:"retire_member,omitempty"`
	HelperMember          string   `json:"helper_member,omitempty"`
	TargetSlots           int      `json:"target_slots,omitempty"`
	ContractTargetSet     bool     `json:"contract_target_set,omitempty"`
	ContractRetireMembers []string `json:"contract_retire_members,omitempty"`
	ContractDrainMembers  []string `json:"contract_drain_members,omitempty"`
	ProposalTag           string   `json:"proposal_tag,omitempty"`
	MergeSources          []string `json:"merge_sources,omitempty"`
	MergeTarget           string   `json:"merge_target,omitempty"`
}

type ledgerRow struct {
	SwarmID    string
	DecisionID string
	ActionID   string
	ActionKind contract.ActionKind
	Status     string
	Plan       actionExecPlan
	Result     *contract.ActionResult
}

type managerActionLedger struct {
	mu     sync.Mutex
	db     *sql.DB
	closed bool
}

func openManagerActionLedger(ctx context.Context, dbPath string) (*managerActionLedger, error) {
	cleanPath := strings.TrimSpace(dbPath)
	if cleanPath == "" || cleanPath == ":memory:" || strings.HasPrefix(cleanPath, "file::memory:") {
		return nil, fmt.Errorf("%w: durable action ledger path is required", ErrTurnLoopInvalidConfig)
	}
	if err := os.MkdirAll(filepath.Dir(cleanPath), 0o700); err != nil {
		return nil, fmt.Errorf("mkdir action ledger dir: %w", err)
	}
	dsn := "file:" + (&url.URL{Path: cleanPath}).EscapedPath() + "?_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=busy_timeout(5000)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if _, err := db.ExecContext(ctx, managerActionLedgerSchema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init manager action ledger schema: %w", err)
	}
	return &managerActionLedger{db: db}, nil
}

func (l *managerActionLedger) Close() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	return l.db.Close()
}

func (l *managerActionLedger) Get(ctx context.Context, swarmID, decisionID, actionID string) (ledgerRow, bool, error) {
	if l == nil {
		return ledgerRow{}, false, ErrTurnLoopDisabled
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ledgerRow{}, false, ErrTurnLoopDisabled
	}
	var kindStr, status, planJSON, resJSON string
	err := l.db.QueryRowContext(ctx,
		`SELECT action_kind, status, plan_json, result_json FROM manager_action_executions WHERE swarm_id=? AND decision_id=? AND action_id=?`,
		swarmID, decisionID, actionID,
	).Scan(&kindStr, &status, &planJSON, &resJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return ledgerRow{}, false, nil
	}
	if err != nil {
		return ledgerRow{}, false, err
	}
	row := ledgerRow{
		SwarmID:    swarmID,
		DecisionID: decisionID,
		ActionID:   actionID,
		ActionKind: contract.ActionKind(kindStr),
		Status:     status,
	}
	if planJSON != "" {
		_ = json.Unmarshal([]byte(planJSON), &row.Plan)
	}
	if resJSON != "" {
		var r contract.ActionResult
		if err := json.Unmarshal([]byte(resJSON), &r); err == nil {
			row.Result = &r
		}
	}
	return row, true, nil
}

func (l *managerActionLedger) RecordInFlight(ctx context.Context, swarmID, decisionID string, action contract.Action, plan actionExecPlan, nowUTC time.Time) error {
	if l == nil {
		return ErrTurnLoopDisabled
	}
	planBytes, err := json.Marshal(plan)
	if err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrTurnLoopDisabled
	}
	_, err = l.db.ExecContext(ctx,
		`INSERT INTO manager_action_executions (swarm_id, decision_id, action_id, action_kind, status, plan_json, result_json, updated_at_ns)
		 VALUES (?, ?, ?, ?, ?, ?, '', ?)
		 ON CONFLICT(swarm_id, decision_id, action_id) DO UPDATE SET
		   plan_json=excluded.plan_json,
		   updated_at_ns=excluded.updated_at_ns
		 WHERE manager_action_executions.status != ?`,
		swarmID, decisionID, action.ActionID, string(action.Kind), ledgerStatusInFlight, string(planBytes), nowUTC.UnixNano(), ledgerStatusSettled,
	)
	return err
}

func (l *managerActionLedger) SealResult(ctx context.Context, swarmID, decisionID string, actionKind contract.ActionKind, res contract.ActionResult, nowUTC time.Time) error {
	if l == nil {
		return ErrTurnLoopDisabled
	}
	resBytes, err := json.Marshal(res)
	if err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrTurnLoopDisabled
	}
	_, err = l.db.ExecContext(ctx,
		`INSERT INTO manager_action_executions (swarm_id, decision_id, action_id, action_kind, status, plan_json, result_json, updated_at_ns)
		 VALUES (?, ?, ?, ?, ?, '{}', ?, ?)
		 ON CONFLICT(swarm_id, decision_id, action_id) DO UPDATE SET
		   status=excluded.status,
		   result_json=excluded.result_json,
		   updated_at_ns=excluded.updated_at_ns`,
		swarmID, decisionID, res.ActionID, string(actionKind), ledgerStatusSettled, string(resBytes), nowUTC.UnixNano(),
	)
	return err
}
