package swarm

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	statebackend "github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	"github.com/WillBeebe/nectere/v2/internal/swarm/views"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

const (
	// DefaultGraphLeaderboardTopN bounds the top-K lists returned by AggregateGraphMetrics and ScanSwarmsGraphLeaderboard.
	DefaultGraphLeaderboardTopN = views.DefaultGraphLeaderboardTopN
	graphMetricsDBTimeout       = 15 * time.Second
)

// DAGTopology captures static DAG shape, critical-path depth, and mid-flight
// mutation telemetry for a single Nexum Swarm.
type DAGTopology = views.DAGTopology

// SwarmGraphRecord holds graph topology and sanitized status/action counters for one swarm.
type SwarmGraphRecord = views.SwarmGraphRecord

// IntPercentiles summarizes discrete distribution statistics (including p50, p90, p95, and max).
type IntPercentiles = views.IntPercentiles

// GraphMetricsPercentiles aggregates p50/p90/p95/max across topology and mutation dimensions.
type GraphMetricsPercentiles = views.GraphMetricsPercentiles

// SwarmScanError records a per-directory failure encountered during ScanSwarmsGraphLeaderboard.
type SwarmScanError = views.SwarmScanError

// GraphMetricsLeaderboard aggregates graph topology, percentiles, histograms, top-K
// leaderboards, and global action/status/mutation totals across multiple swarms.
type GraphMetricsLeaderboard = views.GraphMetricsLeaderboard

// ComputeDAGTopology computes exact Kahn topological layers, edge counts (from
// pending_deps + pinned_deps, gate_deps, and context_refs), and mid-flight DAG
// mutation metrics from snap and board.
func ComputeDAGTopology(snap *SwarmSnapshot, board []BoardEntry) DAGTopology {
	return views.ComputeDAGTopology(snap, board)
}

// BuildSwarmGraphRecord builds a SwarmGraphRecord from an already-loaded snapshot,
// board log, and blackboard log without mutating inputs.
func BuildSwarmGraphRecord(snap *SwarmSnapshot, board []BoardEntry, blackboard []BlackboardEntry) SwarmGraphRecord {
	return views.BuildSwarmGraphRecord(snap, board, blackboard, telemetry.SanitizeOrOther)
}

func sqliteTableExistsTx(ctx context.Context, tx *sql.Tx, table string) (bool, error) {
	var one int
	err := tx.QueryRowContext(ctx, `SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?`, table).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check table %q: %w", table, err)
	}
	return true, nil
}

func detectMetricSQLDriver(candidates []string) string {
	registered := sql.Drivers()
	for _, want := range candidates {
		if slices.Contains(registered, want) {
			return want
		}
	}
	return ""
}

func execMetricReadTx(ctx context.Context, db *sql.DB, fn func(*sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func iterMetricRows(ctx context.Context, tx *sql.Tx, query string, args []any, fn func(*sql.Rows) error) error {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := fn(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

func metricTableColumnsTx(ctx context.Context, tx *sql.Tx, table string) (map[string]bool, error) {
	cols := make(map[string]bool)
	err := iterMetricRows(ctx, tx, fmt.Sprintf("PRAGMA table_info(%s)", table), nil, func(rows *sql.Rows) error {
		var cid int
		var name, typ string
		var notNull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &typ, &notNull, &dflt, &pk); err != nil {
			return err
		}
		cols[strings.ToLower(strings.TrimSpace(name))] = true
		return nil
	})
	return cols, err
}

func loadMetricJSONMapTx[T any](ctx context.Context, tx *sql.Tx, query, swarmID, label string, dst map[string]*T, keyOf func(*T, string) string) error {
	return iterMetricRows(ctx, tx, query, []any{swarmID}, func(rows *sql.Rows) error {
		var key string
		var raw []byte
		if err := rows.Scan(&key, &raw); err != nil {
			return fmt.Errorf("scan %s: %w", label, err)
		}
		var item T
		if err := json.Unmarshal(raw, &item); err != nil {
			return fmt.Errorf("unmarshal %s %q: %w", label, key, err)
		}
		dst[keyOf(&item, key)] = &item
		return nil
	})
}

func queryMetricJSONList[T any](ctx context.Context, tx *sql.Tx, query string, args []any, label string) ([]T, error) {
	var out []T
	err := iterMetricRows(ctx, tx, query, args, func(rows *sql.Rows) error {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return fmt.Errorf("scan %s: %w", label, err)
		}
		var item T
		if err := json.Unmarshal(raw, &item); err != nil {
			return fmt.Errorf("unmarshal %s: %w", label, err)
		}
		out = append(out, item)
		return nil
	})
	return out, err
}

func statMetricArtifact(swarmDir, name string, expectDir bool) (bool, error) {
	info, err := os.Stat(filepath.Join(swarmDir, name))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if expectDir {
		return info.IsDir(), nil
	}
	return !info.IsDir() && info.Size() > 0, nil
}

func openSQLiteReadOnlyForMetrics(dbPath string) (*sql.DB, error) {
	readDSN, err := statebackend.SQLiteColdReadURI(dbPath)
	if err != nil {
		return nil, err
	}
	driver := cmp.Or(detectMetricSQLDriver([]string{"sqlite", "sqlite3", "sqlite_wal"}), "sqlite")
	db, err := sql.Open(driver, readDSN)
	if err != nil {
		return nil, fmt.Errorf("open sqlite read-only %q (driver %q): %w", dbPath, driver, err)
	}
	db.SetMaxOpenConns(1)
	return db, nil
}

func loadSwarmFromSQLiteDB(ctx context.Context, rdb *sql.DB, swarmID string, allowSoleFallback bool) (*SwarmSnapshot, []BoardEntry, []BlackboardEntry, error) {
	if rdb == nil {
		return nil, nil, nil, errors.New("loadSwarmFromSQLiteDB: nil *sql.DB")
	}
	var (
		snap       SwarmSnapshot
		board      []BoardEntry
		blackboard []BlackboardEntry
	)
	err := execMetricReadTx(ctx, rdb, func(tx *sql.Tx) error {
		hasMeta, err := sqliteTableExistsTx(ctx, tx, "swarm_meta")
		if err != nil {
			return err
		}
		if !hasMeta {
			return os.ErrNotExist
		}

		targetID := swarmID
		var status, updatedAtStr string
		var boardSeq int64
		var metaJSON []byte
		err = tx.QueryRowContext(ctx, `SELECT status, board_seq, updated_at, meta_json FROM swarm_meta WHERE swarm_id = ?`, targetID).
			Scan(&status, &boardSeq, &updatedAtStr, &metaJSON)
		if errors.Is(err, sql.ErrNoRows) && allowSoleFallback {
			var foundIDs []string
			type metaRow struct {
				id, status, updatedAt string
				boardSeq              int64
				raw                   []byte
			}
			var sole metaRow
			qErr := iterMetricRows(ctx, tx, `SELECT swarm_id, status, board_seq, updated_at, meta_json FROM swarm_meta LIMIT 2`, nil, func(rows *sql.Rows) error {
				var r metaRow
				if sErr := rows.Scan(&r.id, &r.status, &r.boardSeq, &r.updatedAt, &r.raw); sErr != nil {
					return sErr
				}
				foundIDs = append(foundIDs, r.id)
				if len(foundIDs) == 1 {
					sole = r
				}
				return nil
			})
			if qErr == nil && len(foundIDs) == 1 {
				targetID, status, boardSeq, updatedAtStr, metaJSON = sole.id, sole.status, sole.boardSeq, sole.updatedAt, sole.raw
				err = nil
			}
		}
		if errors.Is(err, sql.ErrNoRows) {
			return os.ErrNotExist
		}
		if err != nil {
			return fmt.Errorf("query swarm_meta for %q: %w", swarmID, err)
		}
		if err := json.Unmarshal(metaJSON, &snap); err != nil {
			return fmt.Errorf("unmarshal swarm_meta for %q: %w", targetID, err)
		}
		snap.SwarmID = cmp.Or(strings.TrimSpace(targetID), snap.SwarmID)
		snap.Status = status
		snap.BoardSeq = uint64(max(int64(0), boardSeq))
		if ts, pErr := time.Parse(time.RFC3339Nano, updatedAtStr); pErr == nil {
			snap.UpdatedAt = ts
		}
		normalizeLoadedSnapshot(&snap)

		if hasMembers, err := sqliteTableExistsTx(ctx, tx, "swarm_members"); err != nil {
			return err
		} else if hasMembers {
			cols, cErr := metricTableColumnsTx(ctx, tx, "swarm_members")
			if cErr != nil {
				return cErr
			}
			hasForkCols := cols["fork_source_conv_id"] && cols["fork_root_conv_id"]
			colsSQL := "name, last_read_seq, last_seen_seq, member_json"
			if hasForkCols {
				colsSQL += ", fork_source_conv_id, fork_root_conv_id"
			}
			if err := iterMetricRows(ctx, tx, "SELECT "+colsSQL+" FROM swarm_members WHERE swarm_id = ?", []any{targetID}, func(rows *sql.Rows) error {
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
				var mem MemberRecord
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
				mem.ForkSourceConvID = cmp.Or(strings.TrimSpace(forkSrc), mem.ForkSourceConvID)
				mem.ForkRootConvID = cmp.Or(strings.TrimSpace(forkRoot), mem.ForkRootConvID)
				snap.Members[mem.Name] = &mem
				return nil
			}); err != nil {
				return err
			}
		}

		if hasTasks, err := sqliteTableExistsTx(ctx, tx, "swarm_tasks"); err != nil {
			return err
		} else if hasTasks {
			if err := loadMetricJSONMapTx(ctx, tx, `SELECT name, task_json FROM swarm_tasks WHERE swarm_id = ?`, targetID, "swarm_tasks", snap.Tasks, func(tr *TaskRecord, k string) string {
				tr.Name = cmp.Or(tr.Name, k)
				return tr.Name
			}); err != nil {
				return err
			}
		}

		if hasAccords, err := sqliteTableExistsTx(ctx, tx, "swarm_accords"); err != nil {
			return err
		} else if hasAccords {
			if err := loadMetricJSONMapTx(ctx, tx, `SELECT gate_id, accord_json FROM swarm_accords WHERE swarm_id = ?`, targetID, "swarm_accords", snap.Accords, func(ac *AccordRecord, k string) string {
				ac.GateID = cmp.Or(ac.GateID, k)
				return ac.GateID
			}); err != nil {
				return err
			}
		}

		if hasBoard, err := sqliteTableExistsTx(ctx, tx, "board_entries"); err != nil {
			return err
		} else if hasBoard {
			if board, err = queryMetricJSONList[BoardEntry](ctx, tx, `SELECT entry_json FROM board_entries WHERE swarm_id = ? ORDER BY seq ASC`, []any{targetID}, "board_entries"); err != nil {
				return err
			}
		}

		if hasBB, err := sqliteTableExistsTx(ctx, tx, "blackboard_entries"); err != nil {
			return err
		} else if hasBB {
			if blackboard, err = queryMetricJSONList[BlackboardEntry](ctx, tx, `SELECT entry_json FROM blackboard_entries WHERE swarm_id = ? ORDER BY seq ASC`, []any{targetID}, "blackboard_entries"); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, nil, nil, err
	}
	return &snap, board, blackboard, nil
}

func loadPersistedFlatFileDir(swarmDir string) (*SwarmSnapshot, []BoardEntry, []BlackboardEntry, error) {
	ff := newFlatFileStateStore(swarmDir)
	snap, err := ff.LoadSnapshot()
	if err != nil {
		return nil, nil, nil, err
	}
	if snap == nil || strings.TrimSpace(snap.SwarmID) == "" {
		return nil, nil, nil, fmt.Errorf("empty swarm_id in %s", filepath.Join(swarmDir, "state.json"))
	}
	board, err := ff.QueryBoard(BoardPageQuery{})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("load board.jsonl in %q: %w", swarmDir, err)
	}
	blackboard, err := ff.LoadBlackboard(snap.SwarmID)
	if err != nil {
		return nil, nil, nil, err
	}
	return snap, board, blackboard, nil
}

func resolvePersistedSQLiteTarget(swarmDir string) (dbPath, swarmID string, allowSoleFallback bool, err error) {
	cleanDir := filepath.Clean(swarmDir)
	swarmID = filepath.Base(cleanDir)
	hasDirectDB, err := statMetricArtifact(cleanDir, "nexum.db", false)
	if err != nil {
		return "", "", false, err
	}
	if hasDirectDB {
		return filepath.Join(cleanDir, "nexum.db"), swarmID, true, nil
	}
	owner, err := readDBOwnerMarker(cleanDir)
	if err != nil {
		return "", "", false, err
	}
	if owner == "" {
		return "", swarmID, false, nil
	}
	ownerDB := filepath.Join(filepath.Dir(cleanDir), owner, "nexum.db")
	info, statErr := os.Stat(ownerDB)
	if statErr != nil {
		return "", swarmID, false, fmt.Errorf("stat owner sqlite db %q for %q: %w", ownerDB, cleanDir, statErr)
	}
	if info.IsDir() || info.Size() == 0 {
		return "", swarmID, false, fmt.Errorf("invalid owner sqlite db %q for %q", ownerDB, cleanDir)
	}
	return ownerDB, swarmID, false, nil
}

func loadPersistedSwarmDirWithBackend(swarmDir string) (*SwarmSnapshot, []BoardEntry, []BlackboardEntry, string, error) {
	swarmDir = strings.TrimSpace(swarmDir)
	if swarmDir == "" {
		return nil, nil, nil, "", errors.New("LoadPersistedSwarmDir: empty swarmDir")
	}
	info, err := os.Stat(swarmDir)
	if err != nil {
		return nil, nil, nil, "", fmt.Errorf("stat swarm dir %q: %w", swarmDir, err)
	}
	if !info.IsDir() {
		return nil, nil, nil, "", fmt.Errorf("swarm path %q is not a directory", swarmDir)
	}

	mode, err := resolveSwarmBackendMode(swarmDir, StoreBackendLocal)
	if err != nil {
		return nil, nil, nil, "", err
	}
	if mode == StoreBackendSQLite {
		dbPath, swarmID, allowSole, rErr := resolvePersistedSQLiteTarget(swarmDir)
		if rErr != nil {
			return nil, nil, nil, "", rErr
		}
		if dbPath != "" {
			rdb, oErr := openSQLiteReadOnlyForMetrics(dbPath)
			if oErr != nil {
				return nil, nil, nil, "", oErr
			}
			ctx, cancel := context.WithTimeout(context.Background(), graphMetricsDBTimeout)
			snap, board, bb, lErr := loadSwarmFromSQLiteDB(ctx, rdb, swarmID, allowSole)
			cancel()
			statebackend.ShrinkSQLiteMemory(rdb)
			_ = rdb.Close()
			if lErr == nil {
				return snap, board, bb, StoreBackendSQLite, nil
			}
			if !errors.Is(lErr, os.ErrNotExist) {
				return nil, nil, nil, "", lErr
			}
			// Fallback to flat-file state.json if nexum.db had no swarm_meta row.
			if _, sErr := os.Stat(filepath.Join(swarmDir, "state.json")); sErr != nil {
				return nil, nil, nil, "", lErr
			}
		}
	}

	snap, board, bb, err := loadPersistedFlatFileDir(swarmDir)
	if err != nil {
		return nil, nil, nil, "", err
	}
	return snap, board, bb, StoreBackendLocal, nil
}

// LoadPersistedSwarmDir loads a persisted swarm directory from either SQLite
// nexum.db (read-only ?mode=ro, including .db_owner tree children) or legacy
// state.json + board.jsonl (+ optional blackboard.jsonl).
func LoadPersistedSwarmDir(swarmDir string) (*SwarmSnapshot, []BoardEntry, []BlackboardEntry, error) {
	snap, board, bb, _, err := loadPersistedSwarmDirWithBackend(swarmDir)
	return snap, board, bb, err
}

// AggregateGraphMetrics aggregates per-swarm SwarmGraphRecord observations into
// percentiles (p50/p90/p95/max), depth histograms, top largest/deepest/most-mutated
// leaderboards, and global action/status/mutation totals.
func AggregateGraphMetrics(records []SwarmGraphRecord, topN ...int) *GraphMetricsLeaderboard {
	return views.AggregateGraphMetrics(records, telemetry.SanitizeOrOther, topN...)
}

func hasAnySwarmMarker(dir string) bool {
	for _, name := range []string{"nexum.db", ".db_owner", "state.json", "nexum"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err == nil {
			return true
		}
	}
	return false
}

// ScanSwarmsGraphLeaderboard scans swarmsDir for persisted SQLite and legacy
// flat-file swarm directories and returns an aggregated GraphMetricsLeaderboard.
func ScanSwarmsGraphLeaderboard(swarmsDir string, topN ...int) (*GraphMetricsLeaderboard, error) {
	swarmsDir = strings.TrimSpace(swarmsDir)
	if swarmsDir == "" {
		return nil, errors.New("ScanSwarmsGraphLeaderboard: empty swarmsDir")
	}
	entries, err := os.ReadDir(swarmsDir)
	if err != nil {
		return nil, fmt.Errorf("read swarms dir %q: %w", swarmsDir, err)
	}

	type scanItem struct {
		dirName   string
		dir       string
		swarmID   string
		allowSole bool
	}
	dbGroups := make(map[string][]scanItem)
	var dbOrder []string
	var directDirs []string
	var scanErrs []SwarmScanError
	skipped := 0

	for _, entry := range entries {
		name := entry.Name()
		if !entry.IsDir() || name == "archive" || strings.HasPrefix(name, ".") {
			continue
		}
		dir := filepath.Join(swarmsDir, name)
		if !hasAnySwarmMarker(dir) {
			skipped++
			continue
		}
		mode, mErr := resolveSwarmBackendMode(dir, StoreBackendLocal)
		if mErr != nil {
			skipped++
			scanErrs = append(scanErrs, SwarmScanError{SwarmID: name, Error: mErr.Error()})
			continue
		}
		if mode == StoreBackendSQLite {
			dbPath, sid, allowSole, rErr := resolvePersistedSQLiteTarget(dir)
			if rErr != nil {
				skipped++
				scanErrs = append(scanErrs, SwarmScanError{SwarmID: name, Error: rErr.Error()})
				continue
			}
			if dbPath != "" {
				if _, exists := dbGroups[dbPath]; !exists {
					dbOrder = append(dbOrder, dbPath)
				}
				dbGroups[dbPath] = append(dbGroups[dbPath], scanItem{
					dirName:   name,
					dir:       dir,
					swarmID:   sid,
					allowSole: allowSole,
				})
				continue
			}
		}
		directDirs = append(directDirs, name)
	}

	var records []SwarmGraphRecord
	for _, dbPath := range dbOrder {
		items := dbGroups[dbPath]
		rdb, oErr := openSQLiteReadOnlyForMetrics(dbPath)
		if oErr != nil {
			for _, it := range items {
				skipped++
				scanErrs = append(scanErrs, SwarmScanError{SwarmID: it.dirName, Error: oErr.Error()})
			}
			continue
		}
		for _, it := range items {
			ctx, cancel := context.WithTimeout(context.Background(), graphMetricsDBTimeout)
			snap, board, bb, lErr := loadSwarmFromSQLiteDB(ctx, rdb, it.swarmID, it.allowSole)
			cancel()
			backend := StoreBackendSQLite
			if lErr != nil && errors.Is(lErr, os.ErrNotExist) {
				if _, sErr := os.Stat(filepath.Join(it.dir, "state.json")); sErr == nil {
					snap, board, bb, lErr = loadPersistedFlatFileDir(it.dir)
					backend = StoreBackendLocal
				}
			}
			if lErr != nil {
				skipped++
				scanErrs = append(scanErrs, SwarmScanError{SwarmID: it.dirName, Error: lErr.Error()})
				continue
			}
			rec := BuildSwarmGraphRecord(snap, board, bb)
			rec.Backend = backend
			records = append(records, rec)
		}
		statebackend.ShrinkSQLiteMemory(rdb)
		_ = rdb.Close()
	}

	for _, name := range directDirs {
		dir := filepath.Join(swarmsDir, name)
		snap, board, bb, backend, lErr := loadPersistedSwarmDirWithBackend(dir)
		if lErr != nil {
			skipped++
			scanErrs = append(scanErrs, SwarmScanError{SwarmID: name, Error: lErr.Error()})
			continue
		}
		rec := BuildSwarmGraphRecord(snap, board, bb)
		rec.Backend = backend
		records = append(records, rec)
	}

	lb := AggregateGraphMetrics(records, topN...)
	lb.SwarmsDir = swarmsDir
	lb.SkippedCount = skipped
	lb.ScanErrors = scanErrs
	return lb, nil
}
