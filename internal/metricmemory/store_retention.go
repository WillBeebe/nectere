package metricmemory

import (
	"context"
	"database/sql"
	"time"
)

const (
	intervalRetention = 48 * time.Hour
	budget            = 256 << 20
	reserve           = 16 << 20
)

// SQLite's page cap allows at most 224 MiB of database. Check the actual WAL
// as well: a pinned reader can prevent automatic checkpointing indefinitely.
// Reserve space for the next bounded batch rather than evicting live roots.
func (s *Store) headroom(ctx context.Context) (bool, error) {
	size, err := s.Size()
	if err != nil {
		return false, err
	}
	if size >= budget-reserve {
		if _, err := s.db.ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`); err != nil {
			return false, err
		}
		size, err = s.Size()
		if err != nil {
			return false, err
		}
		if size >= budget-reserve {
			return false, ErrFull
		}
	}
	return size >= 192<<20, nil
}

// Each write advances maintenance by a bounded batch, including after a long
// outage. Queries always enforce the logical retention horizon independently.
func maintain(ctx context.Context, tx *sql.Tx, now time.Time, early bool) error {
	cutoff := now.Add(-retention).UnixMilli()
	for _, table := range []string{"interval", "hour", "receipt", "root", "checkpoint"} {
		where := "end_ms < ?"
		if table == "checkpoint" {
			where += " AND state IN (1,2)"
		}
		stmt := `DELETE FROM ` + table + ` WHERE rowid IN (SELECT rowid FROM ` + table + ` WHERE ` + where + ` LIMIT 128)`
		if _, err := tx.ExecContext(ctx, stmt, cutoff); err != nil {
			return err
		}
	}
	if !early {
		now = now.Add(-intervalRetention)
	}
	// Never split the currently open hour. Truncation is absolute UTC time,
	// independent of the daemon's local timezone and daylight-saving changes.
	before := now.UTC().Truncate(time.Hour).UnixMilli()
	var first sql.NullInt64
	if err := tx.QueryRowContext(ctx, `SELECT min(end_ms) FROM interval WHERE end_ms>=? AND end_ms<?`, cutoff, before).Scan(&first); err != nil {
		return err
	}
	if !first.Valid {
		return nil
	}
	const hourMS = int64(time.Hour / time.Millisecond)
	slot := first.Int64 / hourMS * hourMS
	// Select and remove the exact same ordered prefix within the transaction.
	// A partial hour (e.g. many short-lived boots) is extended on the next pass.
	const batch = ` FROM interval WHERE end_ms>=? AND end_ms<? ORDER BY end_ms,rowid LIMIT 128`
	const parts = `SELECT end_ms,body,digest FROM (
		SELECT end_ms,body,digest,0 AS ordinal FROM hour WHERE slot=? UNION ALL
		SELECT * FROM (SELECT end_ms,body,digest,rowid` + batch + `) ORDER BY end_ms,ordinal)`
	part, err := combine(ctx, tx, parts, slot, first.Int64, slot+hourMS)
	if err != nil {
		return err
	}
	body, digest, err := encode(part)
	if err != nil {
		return err
	}
	// Reuse the freed pages for the rollup even at max_page_count. This
	// delete and the replacement remain atomic; failure restores all inputs.
	if _, err := tx.ExecContext(ctx, `DELETE FROM interval WHERE rowid IN (SELECT rowid`+batch+`)`, first.Int64, slot+hourMS); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT OR REPLACE INTO hour(slot,end_ms,body,digest) VALUES(?,?,?,?)`, slot, part.EndMS, body, digest)
	return err
}
