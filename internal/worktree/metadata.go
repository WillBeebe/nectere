package worktree

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"time"
)

type worktreeMetaFile struct {
	Version   int             `json:"version"`
	Worktrees map[string]Info `json:"worktrees"`
}

func (m *Manager) ensureRegistry(createIfMissing bool) (*sqliteRegistry, error) {
	if reg := m.fastReg.Load(); reg != nil && m.legacyMigrated.Load() {
		return reg, nil
	}
	dbPath := m.basePath(worktreeDBFileName)
	if dbPath == "" {
		return nil, nil
	}
	jsonPath := m.basePath(metaFileName)

	m.metaMu.Lock()
	defer m.metaMu.Unlock()
	if m.useLegacyFS {
		return nil, nil
	}
	if m.reg == nil {
		if !createIfMissing && !pathExists(jsonPath) && !pathExists(dbPath) {
			return nil, nil
		}
		reg, err := openSQLiteRegistry(dbPath)
		if err != nil {
			if errors.Is(err, errNoSQLiteDriver) {
				m.useLegacyFS = true
				return nil, nil
			}
			return nil, err
		}
		m.reg = reg
	}
	if !m.legacyMigrated.Load() {
		if pathExists(jsonPath) {
			if _, err := m.reg.importLegacyJSON(context.Background(), jsonPath); err != nil {
				return nil, err
			}
		}
		m.legacyMigrated.Store(true)
	}
	m.fastReg.Store(m.reg)
	return m.reg, nil
}

func (m *Manager) loadMetaLocked() (*worktreeMetaFile, error) {
	mf := &worktreeMetaFile{Version: 1, Worktrees: make(map[string]Info)}
	p := m.basePath(metaFileName)
	if p == "" {
		return mf, nil
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		if os.IsNotExist(err) {
			return mf, nil
		}
		return nil, err
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return mf, nil
	}
	if err := json.Unmarshal(raw, mf); err != nil {
		return nil, err
	}
	norm := make(map[string]Info, len(mf.Worktrees))
	for k, info := range mf.Worktrees {
		if n, ok := normalizeWorktreeInfo(k, info); ok {
			if _, exists := norm[n.Path]; !exists || k == n.Path {
				norm[n.Path] = n
			}
		}
	}
	mf.Worktrees = norm
	return mf, nil
}

func (m *Manager) saveMetaLocked(mf *worktreeMetaFile) error {
	p := m.basePath(metaFileName)
	if p == "" {
		return nil
	}
	if err := os.MkdirAll(m.baseDir, 0o700); err != nil {
		return err
	}
	mf.Version = 1
	if mf.Worktrees == nil {
		mf.Worktrees = make(map[string]Info)
	}
	b, err := json.MarshalIndent(mf, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(m.baseDir, ".nectere-wt-meta-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer func() {
		if tmpPath != "" {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(b); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, p); err != nil {
		return err
	}
	tmpPath = ""
	return nil
}

func (m *Manager) withLegacyMeta(fn func(*worktreeMetaFile) (dirty bool)) error {
	if strings.TrimSpace(m.baseDir) == "" {
		return nil
	}
	m.metaMu.Lock()
	defer m.metaMu.Unlock()
	if !m.useLegacyFS {
		return nil
	}
	mf, err := m.loadMetaLocked()
	if err != nil {
		return err
	}
	if fn(mf) {
		return m.saveMetaLocked(mf)
	}
	return nil
}

func (m *Manager) upsertMeta(info Info) error {
	key := cleanAbsPath(info.Path)
	if key == "" {
		return nil
	}
	info.Path = key
	reg, err := m.ensureRegistry(true)
	if err != nil {
		return err
	}
	if reg != nil {
		return reg.upsert(context.Background(), info)
	}
	return m.withLegacyMeta(func(mf *worktreeMetaFile) bool {
		mf.Worktrees[key] = info
		return true
	})
}

func (m *Manager) getMeta(wtPath string) (Info, bool) {
	key := cleanAbsPath(wtPath)
	if key == "" {
		return Info{}, false
	}
	reg, err := m.ensureRegistry(false)
	if err != nil {
		return Info{}, false
	}
	if reg != nil {
		info, ok, gErr := reg.get(context.Background(), key)
		return info, gErr == nil && ok
	}
	var info Info
	var ok bool
	_ = m.withLegacyMeta(func(mf *worktreeMetaFile) bool {
		info, ok = mf.Worktrees[key]
		return false
	})
	return info, ok
}

func (m *Manager) deleteMeta(wtPath string) error {
	key := cleanAbsPath(wtPath)
	if key == "" {
		return nil
	}
	reg, err := m.ensureRegistry(false)
	if err != nil {
		return err
	}
	if reg != nil {
		return reg.delete(context.Background(), key)
	}
	return m.withLegacyMeta(func(mf *worktreeMetaFile) bool {
		if _, ok := mf.Worktrees[key]; !ok {
			return false
		}
		delete(mf.Worktrees, key)
		return true
	})
}

func (m *Manager) hasChildrenInMeta(parentWT string) (bool, []string) {
	key := cleanAbsPath(parentWT)
	if key == "" {
		return false, nil
	}
	reg, err := m.ensureRegistry(false)
	if err != nil {
		return false, nil
	}
	if reg != nil {
		children, cErr := reg.children(context.Background(), key)
		if cErr != nil {
			return false, nil
		}
		return len(children) > 0, children
	}
	var children []string
	_ = m.withLegacyMeta(func(mf *worktreeMetaFile) bool {
		for _, info := range mf.Worktrees {
			if info.ParentWorktree != "" && cleanAbsPath(info.ParentWorktree) == key {
				children = append(children, info.Path)
			}
		}
		return false
	})
	return len(children) > 0, children
}

// GetMetadata returns the persisted worktree metadata for wtPath if tracked.
func (m *Manager) GetMetadata(wtPath string) (*Info, bool) {
	info, ok := m.getMeta(wtPath)
	if !ok {
		return nil, false
	}
	return &info, true
}

type worktreeMetaEntry struct {
	info      Info
	updatedAt time.Time
}

func (m *Manager) listAllMeta(ctx context.Context) (map[string]worktreeMetaEntry, error) {
	out := make(map[string]worktreeMetaEntry)
	if m == nil || strings.TrimSpace(m.baseDir) == "" {
		return out, nil
	}
	reg, err := m.ensureRegistry(false)
	if err != nil {
		return nil, err
	}
	if reg != nil {
		err := retrySQLiteBusy(ctx, func() error {
			clear(out)
			rows, qErr := reg.readDB.QueryContext(ctx, "SELECT "+worktreeCols+", updated_at_ns FROM worktrees ORDER BY path ASC")
			if qErr != nil {
				return qErr
			}
			defer rows.Close()
			for rows.Next() {
				var info Info
				var updatedNS int64
				if sErr := rows.Scan(
					&info.Path, &info.RepoRoot, &info.CommonGitDir, &info.URI, &info.Branch, &info.BaseCommit,
					&info.SnapshotParent, &info.ParentWorktree, &info.ParentBranch, &info.MergedIntoBranch,
					&info.MergedCommit, &info.MergedChildTip, &updatedNS,
				); sErr != nil {
					return sErr
				}
				if norm, ok := normalizeWorktreeInfo("", info); ok {
					var updatedAt time.Time
					if updatedNS > 0 {
						updatedAt = time.Unix(0, updatedNS).UTC()
					}
					out[norm.Path] = worktreeMetaEntry{info: norm, updatedAt: updatedAt}
				}
			}
			return rows.Err()
		})
		return out, err
	}
	if err := m.withLegacyMeta(func(mf *worktreeMetaFile) bool {
		for k, info := range mf.Worktrees {
			if norm, ok := normalizeWorktreeInfo(k, info); ok {
				out[norm.Path] = worktreeMetaEntry{info: norm}
			}
		}
		return false
	}); err != nil {
		return nil, err
	}
	return out, nil
}
