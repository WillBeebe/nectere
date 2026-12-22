// Package sqlstore implements indexed swarm projection state over leased SQL pools.
package sqlstore

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

const (
	sqlStateOpTimeout           = 15 * time.Second
	observeDBSizeSampleInterval = 60 * time.Second
	observeDBSizeWriteStride    = 256
	observeDBSizeByteStride     = 256 << 10
)

type sqlQuerier interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func queryJSONList[T any](ctx context.Context, q sqlQuerier, query string, args []any, label string, post func(T) T) ([]T, error) {
	var out []T
	err := backend.IterRows(ctx, q, query, args, func(rows *sql.Rows) error {
		var raw []byte
		var item T
		if err := rows.Scan(&raw); err != nil {
			return fmt.Errorf("scan %s: %w", label, err)
		}
		if err := json.Unmarshal(raw, &item); err != nil {
			return fmt.Errorf("unmarshal %s: %w", label, err)
		}
		if post != nil {
			item = post(item)
		}
		out = append(out, item)
		return nil
	})
	return out, err
}

type Store struct {
	provider                    backend.DBProvider
	residency                   atomic.Pointer[backend.Residency]
	swarmID, dbPath             string
	depth                       int
	obsWrites                   atomic.Uint64
	obsApproxBytes, obsLastNano atomic.Int64
}

var (
	_ state.SwarmStateStore       = (*Store)(nil)
	_ state.BlackboardPersistence = (*Store)(nil)
)

func New(provider backend.DBProvider, swarmID string, depth int, dbPath string) *Store {
	sid := strings.TrimSpace(swarmID)
	if dbPath == "" {
		if p, ok := provider.(interface{ StateDBPath(string) string }); ok {
			dbPath = p.StateDBPath(sid)
		}
	}
	return &Store{provider: provider, swarmID: sid, depth: max(0, depth), dbPath: dbPath}
}

func (s *Store) BackendMode() string { return backend.StoreBackendSQLite }

// BindResidency installs the optional lease lifetime owner at composition time.
// Standalone adapters retain their existing cached-pool behavior when unbound.
func (s *Store) BindResidency(residency *backend.Residency) error {
	if residency == nil || (!s.residency.CompareAndSwap(nil, residency) && s.residency.Load() != residency) {
		return errors.New("SQL projection residency is nil or already bound")
	}
	return nil
}

func (s *Store) AcquireLease() (*backend.SwarmDBLease, error) {
	if s == nil || s.provider == nil || s.swarmID == "" {
		return nil, errors.New("sqlStateStore has nil provider or empty swarmID")
	}
	if residency := s.residency.Load(); residency != nil {
		return residency.AcquireProjectionLease(s.provider, s.swarmID, s.depth)
	}
	return s.provider.AcquireSwarmDB(s.swarmID, s.depth)
}

func (s *Store) resolveSwarmID(arg string) (string, error) {
	arg = cmp.Or(strings.TrimSpace(arg), s.swarmID)
	if arg == "" || (s.swarmID != "" && arg != s.swarmID) {
		return "", fmt.Errorf("sqlStateStore: invalid swarm_id %q (bound %q)", arg, s.swarmID)
	}
	return arg, nil
}

func withLease[T any](s *Store, fn func(*backend.SwarmDBLease) (T, error)) (T, error) {
	lease, err := s.AcquireLease()
	if err != nil {
		var zero T
		return zero, err
	}
	defer func() { _ = lease.Release() }()
	return fn(lease)
}

func withLeaseVoid(s *Store, fn func(*backend.SwarmDBLease) error) error {
	_, err := withLease(s, func(l *backend.SwarmDBLease) (struct{}, error) { return struct{}{}, fn(l) })
	return err
}

func withSwarmLease[T any](s *Store, swarmID string, fn func(string, *backend.SwarmDBLease) (T, error)) (T, error) {
	sid, err := s.resolveSwarmID(swarmID)
	if err != nil {
		var zero T
		return zero, err
	}
	return withLease(s, func(l *backend.SwarmDBLease) (T, error) { return fn(sid, l) })
}

func (s *Store) withWriteOp(lease *backend.SwarmDBLease, op string, approxBytes int, fn func(context.Context, *sql.DB) error) (retErr error) {
	if lease == nil || lease.WriteDB() == nil {
		return fmt.Errorf("sqlStateStore.%s: nil writeDB", op)
	}
	start := time.Now()
	defer func() {
		if !telemetry.IsDisabled() {
			dur, tel, outcome := time.Since(start), telemetry.Default(), "ok"
			tel.Nexum.ObserveWALFlush(dur)
			if retErr != nil {
				outcome = "error"
			}
			tel.Emit(telemetry.Event{Component: "nexum", Action: op, Outcome: outcome, DurationMs: dur.Milliseconds()})
			if retErr == nil {
				s.observeDBSizeBytes(lease, approxBytes)
			}
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), sqlStateOpTimeout)
	defer cancel()
	if err := lease.EnsureStateSchema(ctx); err != nil {
		return err
	}
	return fn(ctx, lease.WriteDB())
}

func (s *Store) withReadTable(lease *backend.SwarmDBLease, op, table string, fn func(context.Context, *sql.DB) error) error {
	if lease == nil || lease.ReadDB() == nil {
		return fmt.Errorf("sqlStateStore.%s: nil readDB", op)
	}
	ctx, cancel := context.WithTimeout(context.Background(), sqlStateOpTimeout)
	defer cancel()
	exists, err := backend.CachedTableExists(ctx, lease, lease.ReadDB(), nil, table)
	if err != nil || !exists {
		return err
	}
	return fn(ctx, lease.ReadDB())
}

func loadJSONMapTx[T any](ctx context.Context, tx *sql.Tx, query, swarmID, label string, dst map[string]*T, keyOf func(*T, string) string) error {
	return backend.IterRows(ctx, tx, query, []any{swarmID}, func(rows *sql.Rows) error {
		var k string
		var raw []byte
		var rec T
		if err := rows.Scan(&k, &raw); err != nil {
			return fmt.Errorf("scan %s: %w", label, err)
		}
		if err := json.Unmarshal(raw, &rec); err != nil {
			return fmt.Errorf("unmarshal %s %q: %w", label, k, err)
		}
		dst[keyOf(&rec, k)] = &rec
		return nil
	})
}

func (s *Store) LoadSnapshot() (*model.SwarmSnapshot, error) {
	return withLease(s, s.LoadSnapshotWithLease)
}

func (s *Store) LoadSnapshotWithLease(lease *backend.SwarmDBLease) (*model.SwarmSnapshot, error) {
	if lease == nil || lease.ReadDB() == nil {
		return nil, errors.New("sqlStateStore.LoadSnapshotWithLease: nil readDB")
	}
	ctx, cancel := context.WithTimeout(context.Background(), sqlStateOpTimeout)
	defer cancel()
	var snap model.SwarmSnapshot
	err := backend.ExecInTx(ctx, lease.ReadDB(), &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) error {
		exists, err := backend.CachedTableExists(ctx, lease, lease.ReadDB(), tx, "swarm_meta")
		if err != nil {
			return err
		}
		if !exists {
			return os.ErrNotExist
		}
		var status, updatedAtStr string
		var boardSeq int64
		var metaJSON []byte
		err = tx.QueryRowContext(ctx, `SELECT status, board_seq, updated_at, meta_json FROM swarm_meta WHERE swarm_id = ?`, s.swarmID).Scan(&status, &boardSeq, &updatedAtStr, &metaJSON)
		if errors.Is(err, sql.ErrNoRows) {
			return os.ErrNotExist
		}
		if err != nil {
			return fmt.Errorf("query swarm_meta for %q: %w", s.swarmID, err)
		}
		if err := json.Unmarshal(metaJSON, &snap); err != nil {
			return fmt.Errorf("unmarshal swarm_meta for %q: %w", s.swarmID, err)
		}
		snap.SwarmID, snap.Status, snap.BoardSeq = s.swarmID, status, uint64(max(int64(0), boardSeq))
		if ts, pErr := time.Parse(time.RFC3339Nano, updatedAtStr); pErr == nil {
			snap.UpdatedAt = ts
		}
		state.NormalizeLoadedSnapshot(&snap)

		memberCols, err := backend.CachedTableColumns(ctx, lease, lease.ReadDB(), tx, "swarm_members")
		if err != nil {
			return err
		}
		hasForkCols := memberCols["fork_source_conv_id"] && memberCols["fork_root_conv_id"]
		colsSQL := "name, last_read_seq, last_seen_seq, member_json"
		if hasForkCols {
			colsSQL += ", fork_source_conv_id, fork_root_conv_id"
		}
		if err := backend.IterRows(ctx, tx, "SELECT "+colsSQL+" FROM swarm_members WHERE swarm_id = ?", []any{s.swarmID}, func(rows *sql.Rows) error {
			var name, forkSrc, forkRoot string
			var lastRead, lastSeen int64
			var raw []byte
			dest := []any{&name, &lastRead, &lastSeen, &raw}
			if hasForkCols {
				dest = append(dest, &forkSrc, &forkRoot)
			}
			if err := rows.Scan(dest...); err != nil {
				return fmt.Errorf("scan swarm_members: %w", err)
			}
			var mem model.MemberRecord
			if err := json.Unmarshal(raw, &mem); err != nil {
				return fmt.Errorf("unmarshal member %q: %w", name, err)
			}
			mem.Name = cmp.Or(mem.Name, name)
			if lastRead >= 0 {
				mem.LastReadSeq = uint64(lastRead)
			}
			if lastSeen >= 0 {
				mem.LastSeenPromptSeq = uint64(lastSeen)
			}
			mem.ForkSourceConvID, mem.ForkRootConvID = cmp.Or(strings.TrimSpace(forkSrc), mem.ForkSourceConvID), cmp.Or(strings.TrimSpace(forkRoot), mem.ForkRootConvID)
			snap.Members[mem.Name] = &mem
			return nil
		}); err != nil {
			return err
		}
		if err := loadJSONMapTx(ctx, tx, `SELECT name, task_json FROM swarm_tasks WHERE swarm_id = ?`, s.swarmID, "swarm_tasks", snap.Tasks, func(tr *model.TaskRecord, k string) string {
			tr.Name = cmp.Or(tr.Name, k)
			return tr.Name
		}); err != nil {
			return err
		}
		return loadJSONMapTx(ctx, tx, `SELECT gate_id, accord_json FROM swarm_accords WHERE swarm_id = ?`, s.swarmID, "swarm_accords", snap.Accords, func(ac *model.AccordRecord, k string) string {
			ac.GateID = cmp.Or(ac.GateID, k)
			return ac.GateID
		})
	})
	if err != nil {
		return nil, err
	}
	return &snap, nil
}

func (s *Store) SaveSnapshot(snap *model.SwarmSnapshot) error {
	return s.SaveDirty(snap, state.SwarmDirtySet{All: true})
}
func (s *Store) SaveDirty(snap *model.SwarmSnapshot, dirty state.SwarmDirtySet) error {
	if dirty.Empty() {
		return nil
	}
	return withLeaseVoid(s, func(l *backend.SwarmDBLease) error { return s.SaveDirtyWithLease(l, snap, dirty) })
}

func (s *Store) SaveDirtyWithLease(lease *backend.SwarmDBLease, snap *model.SwarmSnapshot, dirty state.SwarmDirtySet) error {
	if dirty.Empty() {
		return nil
	}
	if snap == nil {
		return errors.New("sqlStateStore.SaveDirty: nil SwarmSnapshot")
	}
	swarmID, err := s.resolveSwarmID(snap.SwarmID)
	if err != nil {
		return err
	}
	approxBytes := 256 + len(dirty.Members)*256 + len(dirty.Tasks)*512 + len(dirty.Accords)*512
	if dirty.All {
		approxBytes += len(snap.Members)*256 + len(snap.Tasks)*512 + len(snap.Accords)*512 + 4096
	}
	return s.withWriteOp(lease, "wal_save_dirty", approxBytes, func(ctx context.Context, writeDB *sql.DB) error {
		return backend.ExecInTx(ctx, writeDB, nil, func(tx *sql.Tx) error {
			if dirty.All || dirty.Meta {
				meta := *snap
				meta.Members, meta.Tasks, meta.Accords = nil, nil, nil
				updatedAt := snap.UpdatedAt
				if updatedAt.IsZero() {
					updatedAt = time.Now().UTC()
				}
				if err := upsertJSONTx(ctx, tx, "swarm_meta",
					`INSERT INTO swarm_meta (swarm_id, status, board_seq, updated_at, meta_json) VALUES (?, ?, ?, ?, ?) ON CONFLICT(swarm_id) DO UPDATE SET status=excluded.status, board_seq=excluded.board_seq, updated_at=excluded.updated_at, meta_json=excluded.meta_json`,
					&meta, swarmID, snap.Status, int64(snap.BoardSeq), updatedAt.UTC().Format(time.RFC3339Nano)); err != nil {
					return err
				}
			}
			if err := syncRowsTx(ctx, tx, "swarm_members", "name", swarmID, dirty.All, dirty.DeletedMembers, dirty.Members, snap.Members, UpsertMemberTx); err != nil {
				return err
			}
			if !dirty.All {
				for _, name := range sortedKeys(dirty.CursorMembers) {
					_, full := dirty.Members[name]
					_, del := dirty.DeletedMembers[name]
					if !full && !del && snap.Members[name] != nil {
						mem := snap.Members[name]
						if err := updateMemberCursorOrUpsert(ctx, tx, swarmID, name, mem.LastReadSeq, mem.LastSeenPromptSeq, mem); err != nil {
							return err
						}
					}
				}
			}
			if err := syncRowsTx(ctx, tx, "swarm_tasks", "name", swarmID, dirty.All, dirty.DeletedTasks, dirty.Tasks, snap.Tasks, func(ctx context.Context, tx *sql.Tx, sid, name string, tr *model.TaskRecord) error {
				return upsertJSONTx(ctx, tx, "swarm_tasks "+name, `INSERT INTO swarm_tasks (swarm_id, name, status, assignee, generation, task_json) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(swarm_id, name) DO UPDATE SET status=excluded.status, assignee=excluded.assignee, generation=excluded.generation, task_json=excluded.task_json`, tr, sid, name, tr.Status, tr.Assignee, int64(tr.Generation))
			}); err != nil {
				return err
			}
			return syncRowsTx(ctx, tx, "swarm_accords", "gate_id", swarmID, dirty.All, dirty.DeletedAccords, dirty.Accords, snap.Accords, func(ctx context.Context, tx *sql.Tx, sid, gid string, ac *model.AccordRecord) error {
				return upsertJSONTx(ctx, tx, "swarm_accords "+gid, `INSERT INTO swarm_accords (swarm_id, gate_id, phase, accord_json) VALUES (?, ?, ?, ?) ON CONFLICT(swarm_id, gate_id) DO UPDATE SET phase=excluded.phase, accord_json=excluded.accord_json`, ac, sid, gid, string(ac.Phase))
			})
		})
	})
}

func updateMemberCursorOrUpsert(ctx context.Context, execer interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, swarmID, memberName string, lastRead, lastSeen uint64, fallback *model.MemberRecord) error {
	res, err := execer.ExecContext(ctx, `UPDATE swarm_members SET last_read_seq = ?, last_seen_seq = ? WHERE swarm_id = ? AND name = ?`, int64(lastRead), int64(lastSeen), swarmID, memberName)
	if err != nil {
		return fmt.Errorf("update member cursor %q: %w", memberName, err)
	}
	if rows, rErr := res.RowsAffected(); rErr == nil && rows == 0 && fallback != nil {
		cp := *fallback
		cp.LastReadSeq, cp.LastSeenPromptSeq = lastRead, lastSeen
		if tx, ok := execer.(*sql.Tx); ok {
			return UpsertMemberTx(ctx, tx, swarmID, memberName, &cp)
		}
		if db, ok := execer.(*sql.DB); ok {
			return backend.ExecInTx(ctx, db, nil, func(tx *sql.Tx) error { return UpsertMemberTx(ctx, tx, swarmID, memberName, &cp) })
		}
	}
	return nil
}

func (s *Store) UpdateMemberCursor(snap *model.SwarmSnapshot, memberName string, lastReadSeq, lastSeenSeq uint64) error {
	return withLeaseVoid(s, func(l *backend.SwarmDBLease) error {
		return s.UpdateMemberCursorWithLease(l, snap, memberName, lastReadSeq, lastSeenSeq)
	})
}

func (s *Store) UpdateMemberCursorWithLease(lease *backend.SwarmDBLease, snap *model.SwarmSnapshot, memberName string, lastReadSeq, lastSeenSeq uint64) error {
	if memberName = strings.TrimSpace(memberName); memberName == "" {
		return errors.New("sqlStateStore.UpdateMemberCursor: empty memberName")
	}
	return s.withWriteOp(lease, "wal_update_cursor", 128, func(ctx context.Context, writeDB *sql.DB) error {
		var fb *model.MemberRecord
		if snap != nil {
			fb = snap.Members[memberName]
		}
		return updateMemberCursorOrUpsert(ctx, writeDB, s.swarmID, memberName, lastReadSeq, lastSeenSeq, fb)
	})
}

func (s *Store) AppendBoard(entry model.BoardEntry) error {
	return withLeaseVoid(s, func(l *backend.SwarmDBLease) error { return s.AppendBoardWithLease(l, entry) })
}

func (s *Store) AppendBoardWithLease(lease *backend.SwarmDBLease, entry model.BoardEntry) error {
	if entry.Timestamp.IsZero() {
		entry.Timestamp = time.Now().UTC()
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("marshal board entry: %w", err)
	}
	ch, th, intent, ttl := state.BoardEntryRoutingCols(entry)
	return s.withWriteOp(lease, "wal_append_board", len(raw), func(ctx context.Context, writeDB *sql.DB) error {
		_, err := writeDB.ExecContext(ctx,
			`INSERT INTO board_entries (swarm_id, seq, kind, action, author, task_name, accord_gate_id, channel, thread_id, intent, ttl_hops, entry_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(swarm_id, seq) DO UPDATE SET kind=excluded.kind, action=excluded.action, author=excluded.author, task_name=excluded.task_name, accord_gate_id=excluded.accord_gate_id, channel=excluded.channel, thread_id=excluded.thread_id, intent=excluded.intent, ttl_hops=excluded.ttl_hops, entry_json=excluded.entry_json`,
			s.swarmID, int64(entry.Seq), entry.Kind, entry.Action, entry.Author, entry.TaskName, entry.AccordGateID, ch, th, intent, ttl, raw)
		if err != nil {
			return fmt.Errorf("insert board entry seq=%d: %w", entry.Seq, err)
		}
		return nil
	})
}

func (s *Store) ReadBoard(sinceSeq uint64, limit int) ([]model.BoardEntry, error) {
	return s.QueryBoard(state.BoardPageQuery{SinceSeq: sinceSeq, Limit: limit})
}
func (s *Store) QueryBoard(q state.BoardPageQuery) ([]model.BoardEntry, error) {
	return withLease(s, func(l *backend.SwarmDBLease) ([]model.BoardEntry, error) { return s.QueryBoardWithLease(l, q) })
}
func (s *Store) DigestBoard(q state.BoardPageQuery) (state.BoardDigestCounts, error) {
	return withLease(s, func(l *backend.SwarmDBLease) (state.BoardDigestCounts, error) { return s.DigestBoardWithLease(l, q) })
}

func appendEqFilters(where *[]string, args *[]any, pairs ...[2]string) {
	for _, p := range pairs {
		if p[1] != "" {
			*where, *args = append(*where, p[0]+" = ?"), append(*args, p[1])
		}
	}
}

func appendInFilter(where *[]string, args *[]any, col, single string, multi []string) {
	if v := strings.TrimSpace(single); v != "" {
		*where, *args = append(*where, col+" = ?"), append(*args, v)
		return
	}
	if tokens := state.NormalizeLowerTokens(multi); len(tokens) > 0 {
		*where = append(*where, col+" IN ("+strings.TrimSuffix(strings.Repeat("?,", len(tokens)), ",")+")")
		for _, t := range tokens {
			*args = append(*args, t)
		}
	}
}

func (s *Store) buildBoardWhereSQL(q state.BoardPageQuery) (string, []any) {
	where, args := []string{"swarm_id = ?"}, []any{s.swarmID}
	if q.SinceSeq > 0 {
		where, args = append(where, "seq > ?"), append(args, int64(q.SinceSeq))
	}
	appendEqFilters(&where, &args,
		[2]string{"task_name", strings.TrimSpace(q.TaskName)}, [2]string{"channel", strings.TrimSpace(q.Channel)},
		[2]string{"thread_id", strings.TrimSpace(q.ThreadID)}, [2]string{"intent", strings.ToLower(strings.TrimSpace(q.Intent))},
		[2]string{"accord_gate_id", strings.TrimSpace(q.AccordGateID)}, [2]string{"author", strings.TrimSpace(q.Author)},
	)
	appendInFilter(&where, &args, "kind", q.Kind, q.Kinds)
	appendInFilter(&where, &args, "action", q.Action, q.Actions)
	return strings.Join(where, " AND "), args
}

func (s *Store) DigestBoardWithLease(lease *backend.SwarmDBLease, q state.BoardPageQuery) (state.BoardDigestCounts, error) {
	out := state.BoardDigestCounts{
		ByKind:       make(map[string]int),
		ByAction:     make(map[string]int),
		ByKindAction: make(map[string]int),
	}
	err := s.withReadTable(lease, "DigestBoard", "board_entries", func(ctx context.Context, db *sql.DB) error {
		whereSQL, args := s.buildBoardWhereSQL(q)
		return backend.IterRows(ctx, db, "SELECT kind, action, COUNT(*), COALESCE(MAX(seq), 0) FROM board_entries WHERE "+whereSQL+" GROUP BY kind, action", args, func(rows *sql.Rows) error {
			var kind, action string
			var cnt int
			var maxSeq int64
			if err := rows.Scan(&kind, &action, &cnt, &maxSeq); err != nil {
				return fmt.Errorf("scan digest board_entries: %w", err)
			}
			out.Total += cnt
			if kind != "" {
				out.ByKind[kind] += cnt
			}
			if action != "" {
				out.ByAction[action] += cnt
			}
			actKey := kind
			if action != "" {
				actKey += "/" + action
			}
			out.ByKindAction[actKey] += cnt
			out.LatestSeq = max(out.LatestSeq, uint64(max(int64(0), maxSeq)))
			return nil
		})
	})
	return out, err
}

func (s *Store) QueryBoardMentionsWithLease(lease *backend.SwarmDBLease, q state.BoardPageQuery, memberName string) ([]model.BoardEntry, error) {
	var out []model.BoardEntry
	if memberName == "" {
		return nil, nil
	}
	err := s.withReadTable(lease, "QueryBoardMentions", "board_entries", func(ctx context.Context, db *sql.DB) error {
		whereSQL, args := s.buildBoardWhereSQL(q)
		quotedMember := `"` + memberName + `"`
		query := "SELECT entry_json FROM board_entries WHERE " + whereSQL +
			` AND author != ? AND (instr(CAST(entry_json AS TEXT), ?) > 0 OR instr(CAST(entry_json AS TEXT), '"all"') > 0) ORDER BY seq ASC`
		args = append(args, memberName, quotedMember)
		var qErr error
		out, qErr = queryJSONList[model.BoardEntry](ctx, db, query, args, "board_entries", nil)
		return qErr
	})
	return out, err
}

func (s *Store) CountBoardWithLease(lease *backend.SwarmDBLease, q state.BoardPageQuery) (int, error) {
	var count int
	err := s.withReadTable(lease, "CountBoard", "board_entries", func(ctx context.Context, db *sql.DB) error {
		whereSQL, args := s.buildBoardWhereSQL(q)
		return db.QueryRowContext(ctx, "SELECT COUNT(*) FROM board_entries WHERE "+whereSQL, args...).Scan(&count)
	})
	return count, err
}

func (s *Store) QueryBoardWithLease(lease *backend.SwarmDBLease, q state.BoardPageQuery) ([]model.BoardEntry, error) {
	var out []model.BoardEntry
	err := s.withReadTable(lease, "QueryBoard", "board_entries", func(ctx context.Context, db *sql.DB) error {
		whereSQL, args := s.buildBoardWhereSQL(q)
		tailMode, orderDir := q.Tail && q.SinceSeq == 0 && q.Limit > 0, "ASC"
		if tailMode {
			orderDir = "DESC"
		}
		query := "SELECT entry_json FROM board_entries WHERE " + whereSQL + " ORDER BY seq " + orderDir
		if q.Limit > 0 {
			query, args = query+" LIMIT ?", append(args, q.Limit)
		}
		var err error
		if out, err = queryJSONList[model.BoardEntry](ctx, db, query, args, "board_entries", nil); err != nil {
			return err
		}
		if tailMode {
			slices.Reverse(out)
		}
		return nil
	})
	return out, err
}

func (s *Store) LoadBlackboard(swarmID string) ([]model.BlackboardEntry, error) {
	return withSwarmLease(s, swarmID, func(sid string, lease *backend.SwarmDBLease) ([]model.BlackboardEntry, error) {
		var out []model.BlackboardEntry
		err := s.withReadTable(lease, "LoadBlackboard", "blackboard_entries", func(ctx context.Context, db *sql.DB) (err error) {
			out, err = queryJSONList[model.BlackboardEntry](ctx, db, `SELECT entry_json FROM blackboard_entries WHERE swarm_id = ? ORDER BY seq ASC`, []any{sid}, "blackboard_entries", nil)
			return err
		})
		return out, err
	})
}

func (s *Store) AppendBlackboard(swarmID string, entry model.BlackboardEntry) error {
	_, err := withSwarmLease(s, swarmID, func(sid string, lease *backend.SwarmDBLease) (struct{}, error) {
		if entry.SwarmID != "" && entry.SwarmID != sid {
			return struct{}{}, fmt.Errorf("blackboard entry swarm_id %q does not match target %q", entry.SwarmID, sid)
		}
		entry.SwarmID = cmp.Or(entry.SwarmID, sid)
		raw, err := json.Marshal(entry)
		if err != nil {
			return struct{}{}, fmt.Errorf("marshal blackboard entry: %w", err)
		}
		return struct{}{}, s.withWriteOp(lease, "wal_append_blackboard", len(raw), func(ctx context.Context, writeDB *sql.DB) error {
			return backend.ExecInTx(ctx, writeDB, nil, func(tx *sql.Tx) error {
				if _, err := tx.ExecContext(ctx,
					`INSERT INTO blackboard_entries (swarm_id, seq, id, kind, domain, status, author, entry_sha256, prev_sha256, entry_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
					sid, int64(entry.Seq), entry.ID, entry.Kind, entry.Domain, entry.Status, entry.Author, entry.EntrySHA256, entry.PrevSHA256, raw,
				); err != nil {
					if msg := err.Error(); strings.Contains(msg, "UNIQUE constraint failed") || strings.Contains(msg, "SQLITE_CONSTRAINT_UNIQUE") || strings.Contains(msg, "constraint failed: UNIQUE") {
						return fmt.Errorf("%w: id=%q (%v)", state.ErrDuplicateBlackboardID, entry.ID, err)
					}
					return fmt.Errorf("insert blackboard entry seq=%d id=%q: %w", entry.Seq, entry.ID, err)
				}
				return backend.InsertBlackboardFilesTx(ctx, tx, sid, entry.Seq, entry.Files)
			})
		})
	})
	return err
}

func (s *Store) QueryBlackboard(swarmID string, q model.BlackboardQuery) ([]model.BlackboardEntry, error) {
	return withSwarmLease(s, swarmID, func(sid string, lease *backend.SwarmDBLease) ([]model.BlackboardEntry, error) {
		var out []model.BlackboardEntry
		filePrefix, hasFilesTable := model.NormalizeBlackboardFilePath(q.FilePrefix), false
		err := s.withReadTable(lease, "QueryBlackboard", "blackboard_entries", func(ctx context.Context, db *sql.DB) (err error) {
			where, args := []string{"blackboard_entries.swarm_id = ?"}, []any{sid}
			appendEqFilters(&where, &args,
				[2]string{"blackboard_entries.domain", strings.TrimSpace(q.Domain)},
				[2]string{"blackboard_entries.kind", strings.ToLower(strings.TrimSpace(q.Kind))},
				[2]string{"blackboard_entries.status", strings.ToLower(strings.TrimSpace(q.Status))},
			)
			if q.SinceSeq > 0 {
				where, args = append(where, "blackboard_entries.seq > ?"), append(args, int64(q.SinceSeq))
			}
			if filePrefix != "" {
				if hasFilesTable, err = backend.CachedTableExists(ctx, lease, db, nil, "blackboard_files"); err != nil {
					return err
				}
				if hasFilesTable {
					lo, hi, hasHi := backend.PrefixByteRange(filePrefix)
					cond := "EXISTS (SELECT 1 FROM blackboard_files bf WHERE bf.swarm_id = blackboard_entries.swarm_id AND bf.seq = blackboard_entries.seq AND bf.file >= ?"
					if hasHi {
						where, args = append(where, cond+" AND bf.file < ?)"), append(args, lo, hi)
					} else {
						where, args = append(where, cond+")"), append(args, lo)
					}
				}
			}
			query := "SELECT entry_json FROM blackboard_entries WHERE " + strings.Join(where, " AND ") + " ORDER BY blackboard_entries.seq ASC"
			if q.Limit > 0 && (filePrefix == "" || hasFilesTable) {
				query, args = query+" LIMIT ?", append(args, q.Limit)
			}
			out, err = queryJSONList[model.BlackboardEntry](ctx, db, query, args, "blackboard_entries", nil)
			return err
		})
		if err == nil && filePrefix != "" && !hasFilesTable {
			return model.FilterBlackboardEntries(out, q), nil
		}
		return out, err
	})
}

func upsertJSONTx(ctx context.Context, tx *sql.Tx, label, query string, val any, args ...any) error {
	raw, err := json.Marshal(val)
	if err != nil {
		return fmt.Errorf("marshal %s: %w", label, err)
	}
	if _, err := tx.ExecContext(ctx, query, append(args, raw)...); err != nil {
		return fmt.Errorf("upsert %s: %w", label, err)
	}
	return nil
}

func UpsertMemberTx(ctx context.Context, tx *sql.Tx, swarmID, name string, mem *model.MemberRecord) error {
	return upsertJSONTx(ctx, tx, "swarm_members "+name,
		`INSERT INTO swarm_members (swarm_id, name, conv_id, role, state, last_read_seq, last_seen_seq, fork_source_conv_id, fork_root_conv_id, member_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(swarm_id, name) DO UPDATE SET conv_id=excluded.conv_id, role=excluded.role, state=excluded.state, last_read_seq=excluded.last_read_seq, last_seen_seq=excluded.last_seen_seq, fork_source_conv_id=CASE WHEN swarm_members.fork_source_conv_id != '' THEN swarm_members.fork_source_conv_id ELSE excluded.fork_source_conv_id END, fork_root_conv_id=CASE WHEN swarm_members.fork_root_conv_id != '' THEN swarm_members.fork_root_conv_id ELSE excluded.fork_root_conv_id END, member_json=excluded.member_json`,
		mem, swarmID, name, mem.ConversationID, mem.Role, mem.State, int64(mem.LastReadSeq), int64(mem.LastSeenPromptSeq),
		strings.TrimSpace(mem.ForkSourceConvID), strings.TrimSpace(mem.ForkRootConvID))
}

func syncRowsTx[T any](ctx context.Context, tx *sql.Tx, table, keyCol, swarmID string, all bool, deleted, dirty map[string]struct{}, items map[string]*T, upsert func(context.Context, *sql.Tx, string, string, *T) error) error {
	var toDelete, toUpsert []string
	if all {
		if err := backend.IterRows(ctx, tx, fmt.Sprintf(`SELECT %s FROM %s WHERE swarm_id = ?`, keyCol, table), []any{swarmID}, func(rows *sql.Rows) error {
			var k string
			if err := rows.Scan(&k); err != nil {
				return err
			}
			if items[k] == nil {
				toDelete = append(toDelete, k)
			}
			return nil
		}); err != nil {
			return err
		}
		toUpsert = slices.Sorted(maps.Keys(items))
	} else {
		toDelete = sortedKeys(deleted)
		for _, k := range sortedKeys(dirty) {
			if items[k] == nil {
				toDelete = append(toDelete, k)
			} else {
				toUpsert = append(toUpsert, k)
			}
		}
	}
	if len(toDelete) > 0 {
		delSQL := fmt.Sprintf(`DELETE FROM %s WHERE swarm_id = ? AND %s = ?`, table, keyCol)
		for _, k := range toDelete {
			if _, err := tx.ExecContext(ctx, delSQL, swarmID, k); err != nil {
				return fmt.Errorf("delete %s %q: %w", table, k, err)
			}
		}
	}
	for _, k := range toUpsert {
		if v := items[k]; v != nil {
			if err := upsert(ctx, tx, swarmID, k, v); err != nil {
				return err
			}
		}
	}
	return nil
}

func sortedKeys(m map[string]struct{}) []string { return slices.Sorted(maps.Keys(m)) }

func (s *Store) observeDBSizeBytes(lease *backend.SwarmDBLease, approxBytes int) {
	if telemetry.IsDisabled() || s == nil {
		return
	}
	n := s.obsWrites.Add(1)
	b := s.obsApproxBytes.Add(int64(max(256, approxBytes)))
	nowNano, lastNano := time.Now().UnixNano(), s.obsLastNano.Load()
	if n != 1 && n%observeDBSizeWriteStride != 0 && b < observeDBSizeByteStride && (lastNano == 0 || nowNano-lastNano < int64(observeDBSizeSampleInterval)) {
		return
	}
	s.obsApproxBytes.Store(0)
	s.obsLastNano.Store(nowNano)
	dbPath := s.dbPath
	if dbPath == "" && lease != nil {
		dbPath = lease.StateDBPath(s.swarmID)
	}
	if info, err := os.Stat(dbPath); dbPath != "" && err == nil {
		total := info.Size()
		if walInfo, err := os.Stat(dbPath + "-wal"); err == nil {
			total += walInfo.Size()
		}
		telemetry.Default().Nexum.ObserveDBSize(dbPath, total)
	}
}

// SupportsIndexedBlackboard marks the indexed SQL blackboard query capability.
func (s *Store) SupportsIndexedBlackboard() bool { return true }
