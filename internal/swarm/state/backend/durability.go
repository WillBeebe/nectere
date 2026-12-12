package backend

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/WillBeebe/nexum/v3/nex"
)

// WriteFileDurably is reserved for authoritative checkpoints. Ordinary metadata
// writes can retain the cheaper coalesced/rename-only behavior.
func WriteFileDurably(path string, raw []byte) error {
	if err := makeOperationDirectory(filepath.Dir(path)); err != nil {
		return err
	}
	if err := replaceOperationFile(path, raw); err != nil {
		return err
	}
	return syncOperationDirectory(filepath.Dir(filepath.Dir(path)))
}

// SyncStateDurability completes a SQLite WAL checkpoint and verifies completion.
// In WAL+NORMAL, SQLite syncs WAL before checkpoint and DB after completion:
// https://www.sqlite.org/pragma.html#pragma_synchronous
// Unsupported configurations fail rather than silently weakening acknowledgement.
func (l *SwarmDBLease) SyncStateDurability(ctx context.Context) error {
	if l == nil || l.backend == nil || l.WriteDB() == nil {
		return errors.New("nil durable state lease")
	}
	if l.backend.dialect != nex.SQLDialectSQLite {
		return errors.New("durable SQL projection requires SQLite WAL; use durable file projection for PostgreSQL commitments")
	}
	conn, err := l.WriteDB().Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	var mode string
	var synchronous int
	if err := conn.QueryRowContext(ctx, `PRAGMA journal_mode`).Scan(&mode); err != nil {
		return err
	}
	if err := conn.QueryRowContext(ctx, `PRAGMA synchronous`).Scan(&synchronous); err != nil {
		return err
	}
	if !strings.EqualFold(mode, "wal") || synchronous < 1 {
		return fmt.Errorf("durable state requires WAL and synchronous>=NORMAL (mode=%s synchronous=%d)", mode, synchronous)
	}
	var busy, frames, checkpointed int
	if err := conn.QueryRowContext(ctx, `PRAGMA wal_checkpoint(FULL)`).Scan(&busy, &frames, &checkpointed); err != nil {
		return err
	}
	if busy != 0 || frames < 0 || checkpointed != frames {
		return fmt.Errorf("durable state checkpoint incomplete (busy=%d frames=%d checkpointed=%d)", busy, frames, checkpointed)
	}
	path := ""
	if l.handle != nil {
		path = l.handle.dbPath
	} else if l.backend.dsn != "" {
		path = sqlitePathFromDSN(l.backend.dsn)
	}
	if path == "" {
		return errors.New("durable state database path unavailable")
	}
	if err := syncOperationDirectory(filepath.Dir(path)); err != nil {
		return err
	}
	return syncOperationDirectory(filepath.Dir(filepath.Dir(path)))
}
