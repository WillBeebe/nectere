package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	"github.com/WillBeebe/nexum/v3/nex"
)

type terminalAttentionEntry struct {
	Kind          string `json:"kind,omitempty"`
	DecisionState string `json:"decision_state,omitempty"`
	Summary       string `json:"summary,omitempty"`
	Pending       bool   `json:"pending,omitempty"`
}

type terminalMetaHeader struct {
	SwarmID           string                   `json:"swarm_id"`
	Title             string                   `json:"title"`
	GoalPurpose       string                   `json:"goal_purpose"`
	Status            string                   `json:"status"`
	PermissionPolicy  string                   `json:"permission_policy"`
	CoordinatorConvID string                   `json:"coordinator_conversation_id"`
	NexumGoalID       string                   `json:"nexum_goal_id"`
	NexumPlanHead     string                   `json:"nexum_plan_head"`
	PruneReason       string                   `json:"prune_reason,omitempty"`
	PruneDisposition  string                   `json:"prune_disposition,omitempty"`
	GoalStoreMode     string                   `json:"goal_store_mode,omitempty"`
	ConsensusMode     string                   `json:"consensus_mode,omitempty"`
	Lineage           *model.SwarmLineage      `json:"lineage,omitempty"`
	Recursion         *model.RecursionPolicy   `json:"recursion,omitempty"`
	Budget            *model.TreeBudget        `json:"budget,omitempty"`
	Attention         []terminalAttentionEntry `json:"attention,omitempty"`
	CreatedAt         time.Time                `json:"created_at"`
	UpdatedAt         time.Time                `json:"updated_at"`
	BoardSeq          uint64                   `json:"board_seq"`
	EpochHeight       uint64                   `json:"epoch_height,omitempty"`
	ProtocolVersion   int                      `json:"protocol_version,omitempty"`
	Archived          bool                     `json:"archived,omitempty"`
	Paused            bool                     `json:"paused,omitempty"`
}

// TerminalHeaders shares read-only connections across parallel startup scans
// of swarms in the same database. Close follows completion of all scans.
type TerminalHeaders struct {
	mu    sync.Mutex
	pools map[string]*sql.DB
}

func (h *TerminalHeaders) connection(path string) (*sql.DB, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if db := h.pools[path]; db != nil {
		return db, nil
	}
	uri, err := backend.SQLiteColdReadURI(path)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", uri)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxIdleTime(backend.SQLiteConnMaxIdleTime)
	if h.pools == nil {
		h.pools = make(map[string]*sql.DB)
	}
	h.pools[path] = db
	return db, nil
}

func (h *TerminalHeaders) Close() {
	h.mu.Lock()
	pools := h.pools
	h.pools = nil
	h.mu.Unlock()
	for _, db := range pools {
		backend.ShrinkSQLiteMemory(db)
		_ = db.Close()
	}
}

type TerminalMember struct{ Name, ConversationID, Role, State string }

type TerminalHeader struct {
	Metadata                                                     model.SwarmSnapshot
	Members                                                      []TerminalMember
	Tasks, AcceptedTasks, Accords, OpenAccords, PendingAttention int
	HasClosedQuestion                                            bool
}

// Read returns nil for an active swarm, which requires a full projection on
// startup. Missing, unreadable and obsolete databases fall back to normal load.
func (h *TerminalHeaders) Read(ctx context.Context, path, swarmID string) (*TerminalHeader, error) {
	db, err := h.connection(path)
	if err != nil {
		return nil, err
	}
	return ReadTerminalHeaderFromDB(ctx, db, swarmID)
}

// ReadTerminalHeaderFromDB reads lightweight terminal swarm header metadata and
// counts from an already-open read-only SQLite connection.
func ReadTerminalHeaderFromDB(ctx context.Context, db *sql.DB, swarmID string) (*TerminalHeader, error) {
	var status, updated string
	var seq int64
	var raw []byte
	if err := db.QueryRowContext(ctx, "SELECT status, board_seq, updated_at, meta_json FROM swarm_meta WHERE swarm_id = ?", swarmID).Scan(&status, &seq, &updated, &raw); err != nil {
		return nil, err
	}
	if status == model.SwarmStatusActive {
		return nil, nil
	}
	var meta terminalMetaHeader
	if err := json.Unmarshal(raw, &meta); err != nil {
		return nil, err
	}
	if meta.SwarmID == "" {
		return nil, errors.New("empty swarm ID in terminal header")
	}
	if meta.Status == "" {
		meta.Status = status
	}
	if meta.Status == model.SwarmStatusActive {
		return nil, nil
	}
	if meta.BoardSeq == 0 && seq > 0 {
		meta.BoardSeq = uint64(seq)
	}
	if meta.UpdatedAt.IsZero() {
		meta.UpdatedAt, _ = time.Parse(time.RFC3339Nano, updated)
	}
	pendingAtt := 0
	hasClosedQuestion := false
	for _, ev := range meta.Attention {
		if ev.Pending {
			pendingAtt++
		} else if ev.Kind == "pending_question" &&
			(ev.DecisionState != "" || strings.Contains(ev.Summary, "[SWARM ")) {
			hasClosedQuestion = true
		}
	}
	var attnStubs []model.AttentionEvent
	if pendingAtt > 0 {
		attnStubs = make([]model.AttentionEvent, pendingAtt)
		for i := range attnStubs {
			attnStubs[i].Pending = true
		}
	}
	header := TerminalHeader{
		Metadata: model.SwarmSnapshot{
			SwarmID:           meta.SwarmID,
			Title:             meta.Title,
			GoalPurpose:       meta.GoalPurpose,
			Status:            meta.Status,
			PermissionPolicy:  meta.PermissionPolicy,
			CoordinatorConvID: meta.CoordinatorConvID,
			NexumGoalID:       meta.NexumGoalID,
			NexumPlanHead:     meta.NexumPlanHead,
			PruneReason:       meta.PruneReason,
			PruneDisposition:  meta.PruneDisposition,
			GoalStoreMode:     meta.GoalStoreMode,
			ConsensusMode:     meta.ConsensusMode,
			Lineage:           meta.Lineage,
			Recursion:         meta.Recursion,
			Budget:            meta.Budget,
			Attention:         attnStubs,
			CreatedAt:         meta.CreatedAt,
			UpdatedAt:         meta.UpdatedAt,
			BoardSeq:          meta.BoardSeq,
			EpochHeight:       meta.EpochHeight,
			ProtocolVersion:   meta.ProtocolVersion,
			Archived:          meta.Archived,
			Paused:            meta.Paused,
		},
		PendingAttention:  pendingAtt,
		HasClosedQuestion: hasClosedQuestion,
	}
	err := backend.IterRows(ctx, db, "SELECT name, conv_id, role, state FROM swarm_members WHERE swarm_id = ?", []any{swarmID}, func(rows *sql.Rows) error {
		var m TerminalMember
		if err := rows.Scan(&m.Name, &m.ConversationID, &m.Role, &m.State); err != nil {
			return err
		}
		header.Members = append(header.Members, m)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := db.QueryRowContext(ctx,
		`SELECT
			(SELECT COUNT(*) FROM swarm_tasks WHERE swarm_id = ?),
			(SELECT COALESCE(SUM(CASE WHEN status = ? THEN 1 ELSE 0 END), 0) FROM swarm_tasks WHERE swarm_id = ?),
			(SELECT COUNT(*) FROM swarm_accords WHERE swarm_id = ?),
			(SELECT COALESCE(SUM(CASE WHEN phase = ? THEN 1 ELSE 0 END), 0) FROM swarm_accords WHERE swarm_id = ?)`,
		swarmID, model.TaskStatusAccepted, swarmID, swarmID, string(nex.AccordPhaseOpen), swarmID,
	).Scan(&header.Tasks, &header.AcceptedTasks, &header.Accords, &header.OpenAccords); err != nil {
		return nil, err
	}
	return &header, nil
}
