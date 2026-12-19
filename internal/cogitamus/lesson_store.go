package cogitamus

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"
)

const (
	lessonLimit = 256
	lessonTTL   = 90 * 24 * time.Hour
	lessonBytes = 2 << 20
)

var errInvalidLessons = errors.New("cogitamus: invalid planner lesson snapshot")

// LessonStore holds only locally approved examples. Readers can continue to
// use the previous snapshot while a writer prepares its atomic replacement.
type LessonStore struct {
	path string
	now  func() time.Time
	last atomic.Pointer[lessonSnapshot]
}

type lessonSnapshot struct {
	info os.FileInfo
	rows []storedLesson
}

type storedLesson struct {
	At     int64       `json:"at"`
	Lesson GraphLesson `json:"lesson"`
}

func NewLessonStore(dir string) *LessonStore {
	s := &LessonStore{now: time.Now}
	if dir != "" {
		s.path = filepath.Join(dir, "planner-lessons", "v1.json")
	}
	return s
}

// Examples returns a private copy in insertion order. Expiry applies even
// while the cache is warm. Expired rows leave the file on the next insertion.
func (s *LessonStore) Examples() ([]GraphLesson, error) {
	rows, err := s.load(true)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	cutoff := s.now().Add(-lessonTTL).Unix()
	out := make([]GraphLesson, 0, len(rows))
	for _, row := range rows {
		if row.At > cutoff {
			out = append(out, row.Lesson)
		}
	}
	return out, nil
}

// Save admits one observation per retained swarm digest. Replays do not
// extend its lifetime. Never replace a file that fails fresh validation.
func (s *LessonStore) Save(lesson GraphLesson) (bool, error) {
	if s.path == "" || !lesson.Valid() {
		return false, errInvalidLessons
	}
	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return false, err
	}
	unlock, err := lockLessonDir(dir)
	if err != nil {
		return false, err
	}
	defer unlock()
	rows, err := s.load(false)
	if err != nil {
		return false, err
	}
	now := s.now()
	cutoff := now.Add(-lessonTTL).Unix()
	next := make([]storedLesson, 0, len(rows)+1)
	for _, row := range rows {
		if row.Lesson.ID == lesson.ID {
			if row.Lesson != lesson {
				return false, errors.New("cogitamus: conflicting planner lesson")
			}
			return false, nil
		}
		if row.At > cutoff {
			next = append(next, row)
		}
	}
	next = append(next, storedLesson{now.Unix(), lesson})
	if err := s.write(next[max(0, len(next)-lessonLimit):]); err != nil {
		return false, err
	}
	return true, nil
}

func (s *LessonStore) load(cached bool) ([]storedLesson, error) {
	if s.path == "" {
		return nil, errInvalidLessons
	}
	dir, err := os.Lstat(filepath.Dir(s.path))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !dir.IsDir() {
		return nil, errInvalidLessons
	}
	info, err := os.Lstat(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > lessonBytes {
		return nil, errInvalidLessons
	}
	if prev := s.last.Load(); cached && prev != nil && os.SameFile(info, prev.info) &&
		info.Size() == prev.info.Size() && info.ModTime().Equal(prev.info.ModTime()) {
		return prev.rows, nil
	}
	f, err := os.Open(s.path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, lessonBytes+1))
	if err != nil {
		return nil, err
	}
	// Bound the row count before allocating the fixed-size feature arrays.
	var file struct {
		Rows   []json.RawMessage `json:"rows"`
		SHA256 string            `json:"sha256"`
	}
	if len(raw) > lessonBytes || json.Unmarshal(raw, &file) != nil || len(file.Rows) == 0 || len(file.Rows) > lessonLimit {
		return nil, errInvalidLessons
	}
	rows := make([]storedLesson, len(file.Rows))
	seen := make(map[string]bool, len(rows))
	now := s.now().Unix()
	for i, record := range file.Rows {
		r := &rows[i]
		if json.Unmarshal(record, r) != nil || r.At <= 0 || r.At > now || !r.Lesson.Valid() || seen[r.Lesson.ID] {
			return nil, errInvalidLessons
		}
		seen[r.Lesson.ID] = true
	}
	// Canonical re-encoding checks the digest and rejects even unknown fields.
	expected, err := encodeLessons(rows)
	if err != nil || !bytes.Equal(expected, raw) {
		return nil, errInvalidLessons
	}
	s.last.Store(&lessonSnapshot{info, rows})
	return rows, nil
}

func encodeLessons(rows []storedLesson) ([]byte, error) {
	data, err := json.Marshal(rows)
	if err != nil {
		return nil, err
	}
	return fmt.Appendf(nil, `{"rows":%s,"sha256":"%x"}`, data, sha256.Sum256(data)), nil
}

func (s *LessonStore) write(rows []storedLesson) error {
	raw, err := encodeLessons(rows)
	if err != nil || len(raw) > lessonBytes {
		return errInvalidLessons
	}
	tmp, err := os.CreateTemp(filepath.Dir(s.path), ".lessons-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err = tmp.Write(raw); err == nil {
		err = tmp.Sync()
	}
	info, statErr := tmp.Stat()
	if err = errors.Join(err, statErr, tmp.Close()); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), s.path); err != nil {
		return err
	}
	s.last.Store(&lessonSnapshot{info, rows})
	return nil
}
