package flatfile

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/internal/swarm/model"
)

func readJSONLLines[T any](path string, maxTokenBytes int, skipInvalid bool, cloneFn func(T) T) ([]T, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []T
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), maxTokenBytes)
	for lineNum := 1; sc.Scan(); lineNum++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var item T
		if err := json.Unmarshal([]byte(line), &item); err != nil {
			if skipInvalid {
				continue
			}
			return nil, fmt.Errorf("line %d: %w", lineNum, err)
		}
		if cloneFn != nil {
			item = cloneFn(item)
		}
		out = append(out, item)
	}
	return out, sc.Err()
}

func appendJSONLLineLocked(mu *sync.Mutex, path string, raw []byte) error {
	mu.Lock()
	defer mu.Unlock()
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return err
		}
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	_, wErr := f.Write(append(raw, '\n'))
	return errors.Join(wErr, f.Close())
}

// JSONLBlackboardPersistence persists blackboard entries in an append-only 0600 JSONL file.
type JSONLBlackboardPersistence struct {
	mu   sync.Mutex
	path string
}

func NewJSONLBlackboardPersistence(path string) *JSONLBlackboardPersistence {
	return &JSONLBlackboardPersistence{path: path}
}
func (p *JSONLBlackboardPersistence) Path() string {
	if p == nil {
		return ""
	}
	return p.path
}
func (p *JSONLBlackboardPersistence) LoadBlackboard(_ string) ([]model.BlackboardEntry, error) {
	if p == nil {
		return nil, errors.New("nil jsonl blackboard persistence")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	out, err := readJSONLLines(p.path, 16*1024*1024, false, model.CloneBlackboardEntry)
	if err != nil {
		return nil, fmt.Errorf("load blackboard jsonl: %w", err)
	}
	return out, nil
}
func (p *JSONLBlackboardPersistence) AppendBlackboard(swarmID string, entry model.BlackboardEntry) error {
	if p == nil {
		return errors.New("nil jsonl blackboard persistence")
	}
	if swarmID != "" && entry.SwarmID != "" && entry.SwarmID != swarmID {
		return fmt.Errorf("blackboard entry swarm_id %q does not match target %q", entry.SwarmID, swarmID)
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("marshal blackboard entry: %w", err)
	}
	if err := appendJSONLLineLocked(&p.mu, p.path, raw); err != nil {
		return fmt.Errorf("append blackboard jsonl: %w", err)
	}
	return nil
}
func (p *JSONLBlackboardPersistence) QueryBlackboard(swarmID string, q model.BlackboardQuery) ([]model.BlackboardEntry, error) {
	entries, err := p.LoadBlackboard(swarmID)
	if err != nil {
		return nil, err
	}
	if swarmID != "" {
		entries = slices.DeleteFunc(entries, func(e model.BlackboardEntry) bool { return e.SwarmID != swarmID })
	}
	return model.FilterBlackboardEntries(entries, q), nil
}
