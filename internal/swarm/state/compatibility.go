package state

import (
	"errors"
	"fmt"
	"strings"
)

const (
	CompatibilityFormatVersion = 1
	OperationFormatVersion     = 1
	ReaderRollbackEpoch        = 1
	ReaderRelease              = "p20-reader-v1"
)

var ErrIncompatibleState = errors.New("incompatible durable swarm state")

// CompatibilityMetadata is installed before any record requiring a new reader
// or writer. The rollback epoch identifies a guard-capable release lineage;
// unguarded binaries have epoch zero and require an external launcher guard.
type CompatibilityMetadata struct {
	FormatVersion          int    `json:"format_version"`
	MinimumReader          int    `json:"minimum_reader"`
	MinimumWriter          int    `json:"minimum_writer"`
	MinimumRollbackEpoch   int    `json:"minimum_rollback_epoch"`
	MinimumRollbackRelease string `json:"minimum_rollback_release"`
}

type BinaryCapabilities struct {
	ReaderVersion int    `json:"reader_version"`
	WriterVersion int    `json:"writer_version"`
	RollbackEpoch int    `json:"rollback_epoch"`
	Release       string `json:"release"`
}

// ReaderCapabilities deliberately cannot write the new operation format. This
// release can inspect it, but refuses to run legacy mutation paths over it.
func ReaderCapabilities() BinaryCapabilities {
	return BinaryCapabilities{ReaderVersion: OperationFormatVersion, RollbackEpoch: ReaderRollbackEpoch, Release: ReaderRelease}
}

func CheckCompatibility(metadata CompatibilityMetadata, binary BinaryCapabilities, writable bool) error {
	if metadata.FormatVersion != CompatibilityFormatVersion || metadata.MinimumReader < 1 || metadata.MinimumWriter < 1 ||
		metadata.MinimumRollbackEpoch < 1 || strings.TrimSpace(metadata.MinimumRollbackRelease) == "" {
		return fmt.Errorf("%w: invalid compatibility metadata", ErrIncompatibleState)
	}
	if binary.ReaderVersion < metadata.MinimumReader || binary.RollbackEpoch < metadata.MinimumRollbackEpoch ||
		(writable && binary.WriterVersion < metadata.MinimumWriter) {
		return fmt.Errorf("%w: release %q supports reader=%d writer=%d rollback_epoch=%d; state requires reader=%d writer=%d rollback_epoch=%d (minimum rollback release %q; writable=%t)",
			ErrIncompatibleState, binary.Release, binary.ReaderVersion, binary.WriterVersion, binary.RollbackEpoch,
			metadata.MinimumReader, metadata.MinimumWriter, metadata.MinimumRollbackEpoch, metadata.MinimumRollbackRelease, writable)
	}
	return nil
}
