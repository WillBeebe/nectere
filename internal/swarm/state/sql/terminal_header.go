package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nectere/internal/swarm/state"
	"github.com/WillBeebe/nectere/internal/swarm/state/backend"
	"github.com/WillBeebe/nexum/v3/nex"
)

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
	uri, err := backend.SQLiteReadURI(path, 0)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", uri)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(2)
	if h.pools == nil {
		h.pools = make(map[string]*sql.DB)
	}
	h.pools[path] = db
	return db, nil
}

func (h *TerminalHeaders) Close() {
	for _, db := range h.pools {
		_ = db.Close()
	}
}

type TerminalMember struct{ Name, ConversationID, Role, State string }

type TerminalHeader struct {
	Metadata                                   model.SwarmSnapshot
	Members                                    []TerminalMember
	Tasks, AcceptedTasks, Accords, OpenAccords int
}

// Read returns nil for an active swarm, which requires a full projection on
// startup. Missing, unreadable and obsolete databases fall back to normal load.
func (h *TerminalHeaders) Read(ctx context.Context, path, swarmID string) (*TerminalHeader, error) {
	db, err := h.connection(path)
	if err != nil {
		return nil, err
	}
	var status, updated string
	var seq uint64
	var raw []byte
	if err := db.QueryRowContext(ctx, "SELECT status, board_seq, updated_at, meta_json FROM swarm_meta WHERE swarm_id = ?", swarmID).Scan(&status, &seq, &updated, &raw); err != nil {
		return nil, err
	}
	if status == model.SwarmStatusActive {
		return nil, nil
	}
	var header TerminalHeader
	st := &header.Metadata
	if err := json.Unmarshal(raw, st); err != nil {
		return nil, err
	}
	if st.SwarmID == "" {
		return nil, errors.New("empty swarm ID in terminal header")
	}
	state.NormalizeLoadedSnapshot(st)
	if st.Status == model.SwarmStatusActive {
		return nil, nil
	}
	if st.BoardSeq == 0 {
		st.BoardSeq = seq
	}
	if st.UpdatedAt.IsZero() {
		st.UpdatedAt, _ = time.Parse(time.RFC3339Nano, updated)
	}
	err = backend.IterRows(ctx, db, "SELECT name, conv_id, role, state FROM swarm_members WHERE swarm_id = ?", []any{swarmID}, func(rows *sql.Rows) error {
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
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*), COALESCE(SUM(CASE WHEN status = ? THEN 1 ELSE 0 END), 0) FROM swarm_tasks WHERE swarm_id = ?", model.TaskStatusAccepted, swarmID).Scan(&header.Tasks, &header.AcceptedTasks); err != nil {
		return nil, err
	}
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*), COALESCE(SUM(CASE WHEN phase = ? THEN 1 ELSE 0 END), 0) FROM swarm_accords WHERE swarm_id = ?", string(nex.AccordPhaseOpen), swarmID).Scan(&header.Accords, &header.OpenAccords); err != nil {
		return nil, err
	}
	return &header, nil
}
