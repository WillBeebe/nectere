package backend

import (
	"cmp"
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	EnvGoalStore              = "NECTERE_GOAL_STORE"
	EnvGoalStoreShards        = "NECTERE_GOAL_STORE_SHARDS"
	EnvGoalStoreMaxShardBytes = "NECTERE_GOAL_STORE_MAX_SHARD_BYTES"

	GoalStoreDefault = "default"
	GoalStoreSharded = "sharded"
)

// ShardedGoalStoreOptions configures per-swarm or standalone ShardedGoalStore opening.
type ShardedGoalStoreOptions struct {
	Mode, Backend, Dir, Namespace string
	Enabled                       *bool
	SQLDialect                    nex.SQLDialect
	WriteDB, ReadDB               *sql.DB `json:"-"`
	Key                           []byte  `json:"-"`
	Config                        nex.ShardedGoalStoreConfig
}

func NormalizeGoalStoreMode(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", GoalStoreDefault, "standard", "v2", "legacy":
		return GoalStoreDefault, nil
	case GoalStoreSharded, "v3":
		return GoalStoreSharded, nil
	default:
		return "", fmt.Errorf("unsupported %s=%q (want %q or %q)", EnvGoalStore, raw, GoalStoreDefault, GoalStoreSharded)
	}
}

func GoalStoreModeFromEnv() (string, error) { return NormalizeGoalStoreMode(os.Getenv(EnvGoalStore)) }

func resolveShardedGoalStoreEnabled(opts ShardedGoalStoreOptions) (bool, error) {
	if opts.Enabled != nil {
		return *opts.Enabled, nil
	}
	raw := opts.Mode
	if strings.TrimSpace(raw) == "" {
		raw = os.Getenv(EnvGoalStore)
	}
	mode, err := NormalizeGoalStoreMode(raw)
	return mode == GoalStoreSharded, err
}

func resolveShardedGoalStoreConfig(cfg nex.ShardedGoalStoreConfig) (nex.ShardedGoalStoreConfig, error) {
	out := cfg
	for _, b := range []struct {
		env, label string
		dst        *int
		lo, hi     int
	}{
		{EnvGoalStoreShards, "shard count", &out.ShardCount, nex.MinShardCount, nex.MaxShardCount},
		{EnvGoalStoreMaxShardBytes, "max shard bytes", &out.MaxShardBytes, nex.MinAllowedShardBytes, nex.MaxAllowedShardBytes},
	} {
		if *b.dst == 0 {
			if raw := strings.TrimSpace(os.Getenv(b.env)); raw != "" {
				n, err := strconv.Atoi(raw)
				if err != nil {
					return nex.ShardedGoalStoreConfig{}, fmt.Errorf("invalid %s=%q: %w", b.env, raw, err)
				}
				*b.dst = n
			}
		}
		if *b.dst != 0 && (*b.dst < b.lo || *b.dst > b.hi) {
			return nex.ShardedGoalStoreConfig{}, fmt.Errorf("%w: %s %d outside [%d,%d]", nex.ErrInvalidShardConfig, b.label, *b.dst, b.lo, b.hi)
		}
	}
	return out, nil
}

func resolveShardedGoalOpts(opts ShardedGoalStoreOptions) (bool, nex.ShardedGoalStoreConfig, error) {
	useSharded, err := resolveShardedGoalStoreEnabled(opts)
	if err != nil || !useSharded {
		return false, nex.ShardedGoalStoreConfig{}, err
	}
	cfg, err := resolveShardedGoalStoreConfig(opts.Config)
	return true, cfg, err
}

// OpenShardedGoalStore opens the standalone shard store with this backend's scoped key.
func (b *SQLStoreBackend) OpenShardedGoalStore(swarmID string, opts ShardedGoalStoreOptions) (*nex.ShardedGoalStore, *SwarmDBLease, error) {
	cleanID := sanitizeSQLNamespacePrefix(swarmID)
	if cleanID == "" {
		return nil, nil, fmt.Errorf("invalid swarmID %q for SQL ShardedGoalStore", swarmID)
	}
	cfg, err := resolveShardedGoalStoreConfig(opts.Config)
	if err != nil {
		return nil, nil, err
	}
	lease, err := b.AcquireShardedSwarmDB(swarmID, 0)
	if err != nil {
		return nil, nil, err
	}
	readDB := lease.ReadDB()
	if readDB == lease.WriteDB() {
		readDB = nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	raw, err := nex.OpenSQLShardedGoalStoreWithReadDB(ctx, lease.WriteDB(), readDB, cmp.Or(b.dialect, nex.SQLDialectSQLite), cmp.Or(strings.TrimSpace(opts.Namespace), cleanID+":sharded_goals"), b.vaultKey, cfg)
	if err != nil {
		_ = lease.Release()
		return nil, nil, err
	}
	return raw, lease, nil
}

func (b *LocalEncryptedBackend) OpenShardedGoalStore(swarmID, swarmDir string, fallbackKey []byte, opts ShardedGoalStoreOptions) (*nex.ShardedGoalStore, error) {
	cfg, err := resolveShardedGoalStoreConfig(opts.Config)
	if err != nil {
		return nil, err
	}
	dir := strings.TrimSpace(opts.Dir)
	if dir == "" {
		dir = filepath.Join(cmp.Or(b.baseDir, swarmDir), "nexum", "sharded_goals")
		if b.baseDir != "" {
			dir = filepath.Join(b.baseDir, swarmID, "nexum", "sharded_goals")
		}
	}
	key := b.vaultKey
	if len(key) == 0 {
		key = fallbackKey
	}
	if len(key) != 32 {
		return nil, fmt.Errorf("%w: invalid backend %q or missing 32-byte Key", nex.ErrInvalidShardConfig, "local")
	}
	return nex.OpenLocalShardedGoalStore(dir, key, cfg)
}
