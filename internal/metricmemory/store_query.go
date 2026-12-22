package metricmemory

import (
	"context"
	"database/sql"
	"math"
	"time"

	m "github.com/WillBeebe/nectere/v2/internal/metricmemory/frame"
)

// A span is either one interval or a closed UTC-hour rollup. Never put boot,
// root or task identifiers in this type: the rollup is purely numeric.
type span struct {
	StartMS, EndMS, CoveredMS int64
	Gaps                      uint64
	Values                    m.Values
}

func (p span) Validate() error {
	if p.StartMS <= 0 || p.EndMS < p.StartMS || p.EndMS > m.MaxTimestampMS || p.CoveredMS < 0 {
		return errInvalid
	}
	return p.Values.Validate()
}

// Query reads one committed snapshot. Intervals (including whole hourly
// rollups) are attributed to their last sample. StartMS shows the actual range
// even when an interval straddles since. A zero EndMS means no observations.
func (s *Store) Query(ctx context.Context, since time.Time) (m.Report, error) {
	if s.corrupt.Load() {
		return m.Report{}, ErrCorrupt
	}
	if _, err := s.Size(); err != nil {
		return m.Report{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return m.Report{}, s.sanitize(err)
	}
	defer tx.Rollback()
	from := max(since.UnixMilli(), s.now().Add(-retention).UnixMilli())
	part, err := combine(ctx, tx, `SELECT end_ms,body,digest FROM (
		SELECT end_ms,body,digest,0 AS ordinal FROM hour WHERE end_ms>=?
		UNION ALL SELECT end_ms,body,digest,rowid FROM interval WHERE end_ms>=? ORDER BY end_ms,ordinal)`, from, from)
	if err != nil {
		return m.Report{}, s.sanitize(err)
	}
	r := m.Report{Values: part.Values, StartMS: part.StartMS, EndMS: part.EndMS, CoveredMS: part.CoveredMS, Gaps: part.Gaps}
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM checkpoint WHERE state=2 AND end_ms>=?`, from).Scan(&r.IncompleteBoots); err != nil {
		return m.Report{}, s.sanitize(err)
	}
	if err := addRoots(ctx, tx, from, &r); err != nil {
		return m.Report{}, s.sanitize(err)
	}
	if err := tx.Commit(); err != nil {
		return m.Report{}, s.sanitize(err)
	}
	return r, nil
}

// combine is shared by compaction and queries. Both feed it chronological
// rows; gauge values must not depend on whether compaction has already run.
func combine(ctx context.Context, tx *sql.Tx, query string, args ...any) (span, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return span{}, err
	}
	defer rows.Close()
	var total span
	for rows.Next() {
		var end int64
		var body, digest []byte
		if err := rows.Scan(&end, &body, &digest); err != nil {
			return span{}, err
		}
		var part span
		if err := decode(body, digest, &part); err != nil || part.EndMS != end {
			return span{}, ErrCorrupt
		}
		if total.CoveredMS > math.MaxInt64-part.CoveredMS || total.Gaps > math.MaxUint64-part.Gaps {
			return span{}, ErrCorrupt
		}
		if err := total.Values.Merge(part.Values); err != nil {
			return span{}, ErrCorrupt
		}
		if total.StartMS == 0 || part.StartMS < total.StartMS {
			total.StartMS = part.StartMS
		}
		total.EndMS = end
		total.CoveredMS += part.CoveredMS
		total.Gaps += part.Gaps
	}
	return total, rows.Err()
}

func addRoots(ctx context.Context, tx *sql.Tx, from int64, r *m.Report) error {
	rows, err := tx.QueryContext(ctx, `SELECT id,end_ms,body,digest FROM root WHERE end_ms>=?`, from)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		var end int64
		var body, digest []byte
		if err := rows.Scan(&key, &end, &body, &digest); err != nil {
			return err
		}
		var root m.Root
		if err := decode(body, digest, &root); err != nil || root.Key != key || root.EndMS != end {
			return ErrCorrupt
		}
		// Root validation bounds each bucket and Accepted by Tasks, so the
		// aggregate task count also bounds all of their running sums.
		if r.Tasks > math.MaxUint64-root.Tasks {
			return ErrCorrupt
		}
		r.Roots++
		r.Tasks += root.Tasks
		r.Accepted += root.Accepted
		for i := range r.Elapsed {
			r.Elapsed[i] += root.Elapsed[i]
			r.Rework[i] += root.Rework[i]
		}
		if r.StartMS == 0 || end < r.StartMS {
			r.StartMS = end
		}
		r.EndMS = max(r.EndMS, end)
	}
	return rows.Err()
}
