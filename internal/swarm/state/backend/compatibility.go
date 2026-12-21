package backend

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
)

const CompatibilityFile = "swarm-compatibility.json"

// ReadCompatibility is strictly read-only. Only confirmed absence means legacy
// state; unreadable, empty, malformed, and future metadata fail closed.
func ReadCompatibility(dataDir string) (*state.CompatibilityMetadata, error) {
	path := filepath.Join(dataDir, CompatibilityFile)
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read swarm compatibility: %w", err)
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, 64*1024+1))
	if err != nil {
		return nil, fmt.Errorf("read swarm compatibility: %w", err)
	}
	if len(raw) > 64*1024 {
		return nil, fmt.Errorf("%w: compatibility metadata exceeds size limit", state.ErrIncompatibleState)
	}
	var metadata state.CompatibilityMetadata
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&metadata); err != nil {
		return nil, fmt.Errorf("%w: decode compatibility metadata: %v", state.ErrIncompatibleState, err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return nil, fmt.Errorf("%w: trailing compatibility metadata", state.ErrIncompatibleState)
	}
	// Validate shape independently of a candidate's supported version.
	if metadata.FormatVersion != state.CompatibilityFormatVersion || metadata.MinimumReader < 1 ||
		metadata.MinimumWriter < 1 || metadata.MinimumRollbackEpoch < 1 || metadata.MinimumRollbackRelease == "" {
		return nil, fmt.Errorf("%w: invalid compatibility metadata", state.ErrIncompatibleState)
	}
	return &metadata, nil
}

// Preflight must run before opening stores, creating keys, or enabling admission.
// Passing a target binary's capabilities also supports launcher downgrade checks.
// It cannot make already-released unguarded binaries enforce this check themselves.
func Preflight(dataDir string, binary state.BinaryCapabilities, writable bool) error {
	metadata, err := ReadCompatibility(dataDir)
	if err != nil {
		return err
	}
	if metadata == nil {
		entries, err := os.ReadDir(filepath.Join(dataDir, OperationJournalDirectory))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("inspect operation journal compatibility: %w", err)
		}
		if len(entries) != 0 {
			return fmt.Errorf("%w: operation journal exists without compatibility metadata", state.ErrIncompatibleState)
		}
		return nil
	}
	return state.CheckCompatibility(*metadata, binary, writable)
}
