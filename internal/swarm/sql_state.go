package swarm

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state/flatfile"
	sqlstore "github.com/WillBeebe/nectere/v2/internal/swarm/state/sql"
	"github.com/WillBeebe/nexum/v3/nex"
)

type SwarmDirtySet = state.SwarmDirtySet
type BoardPageQuery = state.BoardPageQuery
type BoardDigestCounts = state.BoardDigestCounts
type SwarmStateStore = state.SwarmStateStore
type swarmDBProvider = backend.DBProvider
type flatFileStateStore = flatfile.Store

// sqlStateStore is a source-compatibility shim for the historical acquireLease helper.
// Mutable projection state and all SQL behavior belong to sqlstore.Store.
type sqlStateStore struct{ *sqlstore.Store }

func (s *sqlStateStore) acquireLease() (*SwarmDBLease, error) { return s.AcquireLease() }
func newSQLStateStore(p swarmDBProvider, id string, depth int) *sqlStateStore {
	return &sqlStateStore{Store: sqlstore.New(p, id, depth, "")}
}
func newFlatFileStateStore(dir string) *flatFileStateStore { return flatfile.New(dir) }
func normalizeLoadedSnapshot(s *SwarmSnapshot)             { state.NormalizeLoadedSnapshot(s) }
func prefixByteRange(p string) (string, string, bool)      { return backend.PrefixByteRange(p) }
func initSQLStateSchema(ctx context.Context, db *sql.DB) error {
	return backend.InitStateSchema(ctx, db)
}
func initSQLStateSchemaForDialect(ctx context.Context, db *sql.DB, d nex.SQLDialect) error {
	return backend.InitStateSchemaForDialect(ctx, db, d)
}

func NewSwarmStateStore(swarmDir, swarmID string, depth int, b StoreBackend) (SwarmStateStore, error) {
	swarmDir, swarmID = strings.TrimSpace(swarmDir), strings.TrimSpace(swarmID)
	if swarmDir == "" {
		return nil, errors.New("NewSwarmStateStore: empty swarmDir")
	}
	mode, sb, _, err := backend.ResolveConcreteBackend(b, swarmDir, swarmID)
	if err != nil {
		return nil, err
	}
	if mode != StoreBackendSQLite || sb == nil || !sb.SupportsStateProjection() {
		if b == nil {
			if err := backend.RequireSwarmBackendMode(swarmDir, StoreBackendLocal, "open flatFileStateStore"); err != nil {
				return nil, err
			}
		}
		return newFlatFileStateStore(swarmDir), nil
	}
	path := ""
	if !sb.HasSharedDB() {
		path = filepath.Join(swarmDir, "nexum.db")
	}
	return &sqlStateStore{Store: sqlstore.New(sb, swarmID, depth, path)}, nil
}

// upsertMemberTx retains the existing migration-test seam; SQL mutation belongs to sqlstore.
func upsertMemberTx(ctx context.Context, tx *sql.Tx, sid, name string, mem *MemberRecord) error {
	return sqlstore.UpsertMemberTx(ctx, tx, sid, name, mem)
}
