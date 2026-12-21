package swarm

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	metrics "github.com/WillBeebe/nectere/v2/internal/metricmemory/frame"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

const (
	metricRootOutcomeVersion = 1
	metricRootKeyDomain      = "nectere-metric-root-v1:"
	metricRootWalkPageSize   = 64
	metricRootBusyTimeoutMS  = 150
	metricRootReadTimeout    = time.Second
	metricRootSQLCachePages  = -256
)

var (
	errMetricRootInvalidArgs = errors.New("metrics: invalid root read arguments")
	errMetricRootUnsafePath  = errors.New("metrics: unsafe swarm storage path")
	errMetricRootNoDriver    = errors.New("metrics: sqlite driver unavailable")
	errMetricRootDeferred    = errors.New("metrics: root read deferred")
	errMetricRootScan        = errors.New("metrics: cannot scan swarm directory")
)

// SetMetricNotify registers a nonblocking callback notified with the root
// swarm ID after an eligible live completed root has durably committed its
// terminal state and released swarm locks. Safe to set or clear after
// NewManager. Callers must never persist the raw ID in the metrics ledger.
func (m *Manager) SetMetricNotify(fn func(string)) {
	if m == nil {
		return
	}
	if fn == nil {
		m.metricNotify.Store(nil)
		return
	}
	m.metricNotify.Store(&fn)
}

func (m *Manager) notifyMetricRoot(id string) {
	if m == nil || id == "" {
		return
	}
	if fn := m.metricNotify.Load(); fn != nil && *fn != nil {
		(*fn)(id)
	}
}

func metricRootsEnabled() bool {
	return os.Getenv("NECTERE_MEMORIA_METRICS") == "local" && !telemetry.IsDisabled()
}

func isLiveMetricEnv() bool {
	if isBenchmarkJevEnv() {
		return false
	}
	if raw := strings.TrimSpace(os.Getenv("NECTERE_JEV_SOURCE")); raw != "" &&
		NormalizeDecisionTrafficSource(raw) != DecisionTrafficSourceLive {
		return false
	}
	if scope := strings.TrimSpace(os.Getenv("NECTERE_USAGE_SCOPE")); scope != "" &&
		!strings.EqualFold(scope, "live") {
		return false
	}
	return true
}

func isLocalRootLineage(swarmID string, l *SwarmLineage) bool {
	if l == nil {
		return true
	}
	return l.ParentSwarmID == "" &&
		l.RemoteParentPeer == "" &&
		l.Depth == 0 &&
		(l.RootSwarmID == "" || l.RootSwarmID == swarmID)
}

func isLocallyOwnedCoordinator(coord *MemberRecord) bool {
	return coord != nil &&
		strings.TrimSpace(coord.ComlinkPeer) == "" &&
		coord.Transport != TransportComlink &&
		!isComlinkConvID(coord.ConversationID)
}

func isExcludedMetricIdentifier(value string) bool {
	return hasTrafficPrefix(value,
		"exercise", "swm-exercise", "sw-exercise",
		"benchmark", "bench", "swm-benchmark", "swm-bench", "sw-benchmark", "sw-bench",
		"held-out", "held_out", "holdout", "swm-held-out", "swm-held_out", "swm-holdout", "sw-held-out", "sw-held_out", "sw-holdout",
		"unclassified", "swm-unclassified", "sw-unclassified",
		"replica", "swm-replica", "sw-replica",
	)
}

func isLiveMetricMarkerValue(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "live", "prod", "production":
		return true
	default:
		return false
	}
}

func hasExcludedMetricTextMarker(text string) bool {
	if strings.TrimSpace(text) == "" {
		return false
	}
	low := strings.ToLower(text)

	for i := 0; i < len(low); {
		open := strings.IndexByte(low[i:], '[')
		if open < 0 {
			break
		}
		open += i
		closeRel := strings.IndexByte(low[open+1:], ']')
		if closeRel < 0 {
			break
		}
		tag := strings.TrimSpace(low[open+1 : open+1+closeRel])
		switch tag {
		case "exercise", "benchmark", "bench", "benchmark-soak",
			"held-out", "held_out", "holdout", "unclassified", "replica":
			return true
		}
		for _, prefix := range []string{
			"scope:", "scope=",
			"usage_scope:", "usage_scope=",
			"metric_scope:", "metric_scope=",
			"traffic:", "traffic=",
			"traffic_source:", "traffic_source=",
			"decisions:", "decisions=",
			"decision_source:", "decision_source=",
			"decisions_source:", "decisions_source=",
		} {
			if rest, ok := strings.CutPrefix(tag, prefix); ok && strings.TrimSpace(rest) != "" && !isLiveMetricMarkerValue(rest) {
				return true
			}
		}
		i = open + 1 + closeRel + 1
	}

	for _, key := range []string{
		"usage_scope=", "metric_scope=", "traffic_source=", "decision_source=", "decisions_source=",
	} {
		searchFrom := 0
		for searchFrom < len(low) {
			idx := strings.Index(low[searchFrom:], key)
			if idx < 0 {
				break
			}
			pos := searchFrom + idx
			if pos > 0 && isAlphaNumOrUnderscore(low[pos-1]) {
				searchFrom = pos + len(key)
				continue
			}
			valStart := pos + len(key)
			valEnd := valStart
			for valEnd < len(low) && isMarkerValueChar(low[valEnd]) {
				valEnd++
			}
			if val := low[valStart:valEnd]; val != "" && !isLiveMetricMarkerValue(val) {
				return true
			}
			searchFrom = valEnd
		}
	}
	return false
}

func isExcludedMetricTraffic(swarmID, title, goal, coordConvID string) bool {
	if isBenchmarkSoakTitle(title) {
		return true
	}
	if isExcludedMetricIdentifier(swarmID) || isExcludedMetricIdentifier(coordConvID) {
		return true
	}
	if hasExcludedMetricTextMarker(title) || hasExcludedMetricTextMarker(goal) {
		return true
	}
	src := ClassifyDecisionTrafficSource(DecisionTrafficContext{
		SwarmID:     swarmID,
		Title:       title,
		GoalPurpose: goal,
		RunID:       coordConvID,
	})
	return src != DecisionTrafficSourceLive
}

type metricTaskProjectionInput struct {
	Status          string
	CreatedAt       time.Time
	UpdatedAt       time.Time
	ClaimedAt       *time.Time
	ReportedAt      *time.Time
	Generation      uint64
	InfraRetryCount int
	CodeReworkCount int
	ReworkPresent   bool
}

// projectMetricRootOutcome is the pure numeric projection for an eligible
// completed root. It reuses the accepted-task timing validity checks from
// MemoriaEvents and preserves unknown/missing elapsed and code-rework counts
// in the 4th bucket (metrics.UnknownBucket) without coercing missing values to 0.
func projectMetricRootOutcome(createdAt, endAt time.Time, tasks []metricTaskProjectionInput) (model.MetricRootOutcome, bool) {
	if createdAt.IsZero() || endAt.IsZero() || endAt.Before(createdAt) {
		return model.MetricRootOutcome{}, false
	}
	endMS := endAt.UnixMilli()
	if endMS <= 0 || endMS > metrics.MaxTimestampMS {
		return model.MetricRootOutcome{}, false
	}
	out := model.MetricRootOutcome{
		Version: metricRootOutcomeVersion,
		EndMS:   endMS,
	}
	for _, t := range tasks {
		out.Tasks++
		if t.Status != TaskStatusAccepted {
			continue
		}
		out.Accepted++
		if t.ClaimedAt != nil && t.ReportedAt != nil &&
			!t.CreatedAt.IsZero() && !t.UpdatedAt.IsZero() &&
			!t.CreatedAt.Before(createdAt) && !t.ClaimedAt.Before(t.CreatedAt) &&
			t.ReportedAt.After(*t.ClaimedAt) && !t.UpdatedAt.Before(*t.ReportedAt) && !t.UpdatedAt.After(endAt) {
			if class, err := experience.DurationClass(t.ReportedAt.Sub(*t.ClaimedAt)); err == nil && class >= 0 && class < 3 {
				out.Elapsed[class]++
			} else {
				out.Elapsed[metrics.UnknownBucket]++
			}
		} else {
			out.Elapsed[metrics.UnknownBucket]++
		}
		switch {
		case !t.ReworkPresent || t.CodeReworkCount < 0 || t.Generation == 0:
			out.Rework[metrics.UnknownBucket]++
		case t.CodeReworkCount == 0 && t.Generation > 1 && int(t.Generation)-1 > t.InfraRetryCount:
			// Multi-generation task with zero recorded code reworks and unexplained
			// prior attempts: treat rework count as unknown rather than coercing to 0.
			out.Rework[metrics.UnknownBucket]++
		case t.CodeReworkCount == 0:
			out.Rework[0]++
		case t.CodeReworkCount == 1:
			out.Rework[1]++
		default:
			out.Rework[2]++
		}
	}
	return out, true
}

func (m *Manager) projectEligibleMetricRootLocked(ls *liveSwarm, endAt time.Time) (model.MetricRootOutcome, bool) {
	if ls == nil || ls.depth != 0 || !ls.aggregate.Hydrated() {
		return model.MetricRootOutcome{}, false
	}
	if ls.aggregate.Status() != SwarmStatusCompleted || ls.aggregate.MetricOutcome() != nil {
		return model.MetricRootOutcome{}, false
	}
	if !isLiveMetricEnv() {
		return model.MetricRootOutcome{}, false
	}
	sid := ls.aggregate.SwarmID()
	if !isSafeSwarmDirName(sid) {
		return model.MetricRootOutcome{}, false
	}
	if !isLocalRootLineage(sid, ls.aggregate.Lineage()) {
		return model.MetricRootOutcome{}, false
	}
	if !isLocallyOwnedCoordinator(ls.aggregate.Member(RoleCoordinator)) {
		return model.MetricRootOutcome{}, false
	}
	title := ls.aggregate.Title()
	goal := ls.aggregate.GoalPurpose()
	coordConv := ls.aggregate.CoordinatorConvID()
	if isExcludedMetricTraffic(sid, title, goal, coordConv) {
		return model.MetricRootOutcome{}, false
	}
	explicit, detected := m.lookupSwarmSourceState(sid)
	if (explicit != "" && explicit != DecisionTrafficSourceLive) ||
		(detected != "" && detected != DecisionTrafficSourceLive) {
		return model.MetricRootOutcome{}, false
	}

	taskMap := ls.aggregate.Tasks()
	inputs := make([]metricTaskProjectionInput, 0, len(taskMap))
	for _, t := range taskMap {
		if t == nil {
			continue
		}
		inputs = append(inputs, metricTaskProjectionInput{
			Status:          t.Status,
			CreatedAt:       t.CreatedAt,
			UpdatedAt:       t.UpdatedAt,
			ClaimedAt:       t.ClaimedAt,
			ReportedAt:      t.ReportedAt,
			Generation:      t.Generation,
			InfraRetryCount: t.InfraRetryCount,
			CodeReworkCount: t.CodeReworkCount,
			ReworkPresent:   true,
		})
	}
	return projectMetricRootOutcome(ls.aggregate.CreatedAt(), endAt, inputs)
}

func metricRootKey(id string, key []byte) (string, error) {
	if id == "" || len(key) == 0 {
		return "", errMetricRootInvalidArgs
	}
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(metricRootKeyDomain))
	mac.Write([]byte(id))
	return hex.EncodeToString(mac.Sum(nil)), nil
}

func isSafeSwarmDirName(id string) bool {
	if id == "" || id == "." || id == ".." {
		return false
	}
	return filepath.Base(id) == id && !strings.ContainsAny(id, `/\`)
}

func resolveSafeSwarmsDir(dataDir string) (string, bool, error) {
	if dataDir == "" {
		return "", false, errMetricRootInvalidArgs
	}
	info, err := os.Lstat(dataDir)
	if errors.Is(err, os.ErrNotExist) {
		return "", false, nil
	}
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", false, errMetricRootUnsafePath
	}
	swarmsDir := filepath.Join(dataDir, "swarms")
	sInfo, err := os.Lstat(swarmsDir)
	if errors.Is(err, os.ErrNotExist) {
		return "", false, nil
	}
	if err != nil || !sInfo.IsDir() || sInfo.Mode()&os.ModeSymlink != 0 {
		return "", false, errMetricRootUnsafePath
	}
	return swarmsDir, true, nil
}

// checkMetricSQLiteFiles verifies the database and any SQLite side files are
// regular files (never symlinks) without rejecting active WAL files.
func checkMetricSQLiteFiles(dbPath string) (exists bool, err error) {
	main, err := os.Lstat(dbPath)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, errMetricRootDeferred
	}
	if main.Mode()&os.ModeSymlink != 0 {
		return false, errMetricRootUnsafePath
	}
	if !main.Mode().IsRegular() || main.Size() == 0 {
		return false, nil
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		info, sErr := os.Lstat(dbPath + suffix)
		if errors.Is(sErr, os.ErrNotExist) {
			continue
		}
		if sErr != nil {
			return false, errMetricRootDeferred
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return false, errMetricRootUnsafePath
		}
	}
	return true, nil
}

func metricRootSQLiteURI(dbPath string) (string, error) {
	absPath, err := filepath.Abs(dbPath)
	if err != nil {
		return "", errMetricRootUnsafePath
	}
	slashPath := filepath.ToSlash(absPath)
	if !strings.HasPrefix(slashPath, "/") {
		slashPath = "/" + slashPath
	}
	rawQuery := fmt.Sprintf(
		"mode=ro&_pragma=busy_timeout(%d)&_pragma=query_only(ON)&_pragma=temp_store(MEMORY)&_pragma=cache_size(%d)&_pragma=trusted_schema(OFF)",
		metricRootBusyTimeoutMS, metricRootSQLCachePages,
	)
	return (&url.URL{Scheme: "file", Path: slashPath, RawQuery: rawQuery}).String(), nil
}

func readMetricRootFromDB(ctx context.Context, dbPath, id string, key []byte) (metrics.Root, bool, error) {
	if err := ctx.Err(); err != nil {
		return metrics.Root{}, false, err
	}
	rootKey, err := metricRootKey(id, key)
	if err != nil {
		return metrics.Root{}, false, err
	}
	exists, err := checkMetricSQLiteFiles(dbPath)
	if err != nil || !exists {
		return metrics.Root{}, false, err
	}
	driver := detectMetricSQLDriver([]string{"sqlite", "sqlite3"})
	if driver == "" {
		return metrics.Root{}, false, errMetricRootNoDriver
	}
	dsn, err := metricRootSQLiteURI(dbPath)
	if err != nil {
		return metrics.Root{}, false, err
	}
	db, err := sql.Open(driver, dsn)
	if err != nil {
		return metrics.Root{}, false, errMetricRootDeferred
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(0)

	var (
		out   metrics.Root
		found bool
	)
	err = execMetricReadTx(ctx, db, func(tx *sql.Tx) error {
		hasMeta, err := sqliteTableExistsTx(ctx, tx, "swarm_meta")
		if err != nil || !hasMeta {
			return err
		}
		var status string
		var raw []byte
		err = tx.QueryRowContext(ctx, `SELECT status, meta_json FROM swarm_meta WHERE swarm_id = ?`, id).Scan(&status, &raw)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if status != SwarmStatusCompleted {
			return nil
		}

		var meta struct {
			SwarmID           string                   `json:"swarm_id"`
			Status            string                   `json:"status"`
			Title             string                   `json:"title"`
			GoalPurpose       string                   `json:"goal_purpose"`
			CoordinatorConvID string                   `json:"coordinator_conversation_id"`
			CreatedAt         time.Time                `json:"created_at"`
			Lineage           *model.SwarmLineage      `json:"lineage"`
			MetricOutcome     *model.MetricRootOutcome `json:"metric_root_outcome"`
		}
		if err := json.Unmarshal(raw, &meta); err != nil {
			return nil
		}
		// Never infer eligibility from a missing persisted outcome marker.
		mo := meta.MetricOutcome
		if mo == nil || mo.Version != metricRootOutcomeVersion {
			return nil
		}
		if meta.SwarmID != "" && meta.SwarmID != id {
			return nil
		}
		if meta.Status != "" && meta.Status != SwarmStatusCompleted {
			return nil
		}
		if !isLocalRootLineage(id, meta.Lineage) {
			return nil
		}
		if isExcludedMetricTraffic(id, meta.Title, meta.GoalPurpose, meta.CoordinatorConvID) {
			return nil
		}
		if meta.CreatedAt.IsZero() || mo.EndMS < meta.CreatedAt.UnixMilli() {
			return nil
		}

		hasMembers, err := sqliteTableExistsTx(ctx, tx, "swarm_members")
		if err != nil {
			return err
		}
		if hasMembers {
			var remoteCoord bool
			mErr := iterMetricRows(ctx, tx, `SELECT conv_id,
				coalesce(json_extract(cast(member_json AS TEXT), '$.comlink_peer'), ''),
				coalesce(json_extract(cast(member_json AS TEXT), '$.transport'), '')
				FROM swarm_members WHERE swarm_id = ? AND (name = ? OR role = ?)`,
				[]any{id, RoleCoordinator, RoleCoordinator}, func(rows *sql.Rows) error {
					var convID, peer, transport string
					if err := rows.Scan(&convID, &peer, &transport); err != nil {
						return err
					}
					if strings.TrimSpace(peer) != "" || transport == TransportComlink || isComlinkConvID(convID) {
						remoteCoord = true
					}
					return nil
				})
			if mErr != nil {
				return mErr
			}
			if remoteCoord {
				return nil
			}
		}

		candidate := metrics.Root{
			Key:      rootKey,
			EndMS:    mo.EndMS,
			Tasks:    mo.Tasks,
			Accepted: mo.Accepted,
			Elapsed:  mo.Elapsed,
			Rework:   mo.Rework,
		}
		if candidate.Validate() != nil {
			return nil
		}
		out = candidate
		found = true
		return nil
	})
	if err != nil {
		if ctx.Err() != nil {
			return metrics.Root{}, false, ctx.Err()
		}
		// Never leak SQLite paths, IDs, or row text; signal deferred retry.
		return metrics.Root{}, false, errMetricRootDeferred
	}
	return out, found, nil
}

// ReadMetricRoot reads the persisted numeric outcome projection for one root
// swarm under daemon dataDir using a read-only SQLite connection. It requires
// explicit persisted eligibility evidence and never leaks raw identifiers.
func ReadMetricRoot(ctx context.Context, dataDir, id string, key []byte) (metrics.Root, bool, error) {
	if err := ctx.Err(); err != nil {
		return metrics.Root{}, false, err
	}
	if dataDir == "" || len(key) == 0 || !isSafeSwarmDirName(id) {
		return metrics.Root{}, false, errMetricRootInvalidArgs
	}
	swarmsDir, exists, err := resolveSafeSwarmsDir(dataDir)
	if err != nil || !exists {
		return metrics.Root{}, false, err
	}
	swarmDir := filepath.Join(swarmsDir, id)
	info, err := os.Lstat(swarmDir)
	if errors.Is(err, os.ErrNotExist) {
		return metrics.Root{}, false, nil
	}
	if err != nil {
		return metrics.Root{}, false, errMetricRootDeferred
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return metrics.Root{}, false, errMetricRootUnsafePath
	}
	if !info.IsDir() {
		return metrics.Root{}, false, nil
	}
	return readMetricRootFromDB(ctx, filepath.Join(swarmDir, "nexum.db"), id, key)
}

// WalkMetricRoots streams persisted numeric outcomes for all eligible completed
// root swarms under daemon dataDir in bounded directory pages. Busy or locked
// databases are skipped without halting the sweep and return a deferred error
// so the caller retries on a later periodic reconciliation pass.
func WalkMetricRoots(ctx context.Context, dataDir string, key []byte, emit func(metrics.Root) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if dataDir == "" || len(key) == 0 || emit == nil {
		return errMetricRootInvalidArgs
	}
	swarmsDir, exists, err := resolveSafeSwarmsDir(dataDir)
	if err != nil || !exists {
		return err
	}
	dir, err := os.Open(swarmsDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return errMetricRootScan
	}
	defer dir.Close()

	var deferred bool
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		entries, readErr := dir.ReadDir(metricRootWalkPageSize)
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			// DirEntry.IsDir returns false for symlinks and non-directories.
			if !entry.IsDir() {
				continue
			}
			id := entry.Name()
			if !isSafeSwarmDirName(id) {
				continue
			}
			opCtx, cancel := context.WithTimeout(ctx, metricRootReadTimeout)
			root, ok, err := readMetricRootFromDB(opCtx, filepath.Join(swarmsDir, id, "nexum.db"), id, key)
			cancel()
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err != nil {
				if errors.Is(err, errMetricRootNoDriver) {
					return err
				}
				if errors.Is(err, errMetricRootUnsafePath) {
					continue
				}
				deferred = true
				continue
			}
			if !ok {
				continue
			}
			if err := emit(root); err != nil {
				return err
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return errMetricRootScan
		}
	}
	if deferred {
		return errMetricRootDeferred
	}
	return nil
}
