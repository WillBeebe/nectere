package backend

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
)

const (
	EnvOperationJournal    = "NECTERE_OPERATION_JOURNAL"
	EnvRollbackGuardBinary = "NECTERE_ROLLBACK_GUARD_BINARY"
	EnvRollbackGuardSHA256 = "NECTERE_ROLLBACK_GUARD_SHA256"
)

var ErrJournalDisabled = errors.New("durable operation journal requires verified rollout approval")

// JournalPermit is issued only after checking an actual pinned rollback binary.
// It is not a persisted boolean that can silently outlive the installed guard.
type JournalPermit struct {
	metadata state.CompatibilityMetadata
	checked  bool
}

func (p *JournalPermit) CompatibilityMetadata() (state.CompatibilityMetadata, error) {
	if p == nil || !p.checked {
		return state.CompatibilityMetadata{}, ErrJournalDisabled
	}
	return p.metadata, nil
}

func WriterCapabilities() state.BinaryCapabilities {
	capabilities := state.ReaderCapabilities()
	capabilities.WriterVersion = state.OperationFormatVersion
	capabilities.Release = "p20-writer-v1"
	return capabilities
}

func AuthorizeJournal(ctx context.Context, guardPath, expectedSHA256 string) (*JournalPermit, error) {
	if strings.TrimSpace(guardPath) == "" || len(expectedSHA256) != sha256.Size*2 {
		return nil, fmt.Errorf("%w: provide %s and %s", ErrJournalDisabled, EnvRollbackGuardBinary, EnvRollbackGuardSHA256)
	}
	if _, err := hex.DecodeString(expectedSHA256); err != nil {
		return nil, fmt.Errorf("%w: invalid rollback guard SHA256", ErrJournalDisabled)
	}
	f, err := os.Open(guardPath)
	if err != nil {
		return nil, fmt.Errorf("%w: open rollback guard: %v", ErrJournalDisabled, err)
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0111 == 0 || info.Mode().Perm()&0022 != 0 {
		f.Close()
		return nil, fmt.Errorf("%w: rollback guard must be an executable regular file not writable by group/others", ErrJournalDisabled)
	}
	// Probe the exact bytes we hash in an empty data directory. Older releases
	// may treat an unrecognized command-line flag as a normal daemon startup.
	defer f.Close()
	dir, err := os.MkdirTemp("", "nectere-guard-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	probePath := filepath.Join(dir, "guard")
	dst, err := os.OpenFile(probePath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0700)
	if err != nil {
		return nil, err
	}
	hash := sha256.New()
	_, copyErr := io.Copy(io.MultiWriter(dst, hash), f)
	if err := errors.Join(copyErr, dst.Close()); err != nil {
		return nil, fmt.Errorf("%w: stage rollback guard: %v", ErrJournalDisabled, err)
	}
	if hex.EncodeToString(hash.Sum(nil)) != strings.ToLower(expectedSHA256) {
		return nil, fmt.Errorf("%w: rollback guard digest mismatch", ErrJournalDisabled)
	}
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(probeCtx, probePath, "--state-compatibility")
	cmd.Dir = dir
	cmd.Env = []string{"PATH=/usr/bin:/bin", "HOME=" + dir, "PLUGIN_ROOT=" + dir, "PLUGIN_DATA=" + dir, "ANTIGRAVITY_EXECUTABLE_DATA_DIR=" + dir}
	cmd.WaitDelay = time.Second
	var output bytes.Buffer
	cmd.Stdout = &boundedJournalOutput{buffer: &output, remaining: 64 << 10}
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("%w: rollback guard capability probe: %v", ErrJournalDisabled, err)
	}
	var candidate state.BinaryCapabilities
	decoder := json.NewDecoder(&output)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&candidate); err != nil {
		return nil, fmt.Errorf("%w: invalid rollback capabilities: %v", ErrJournalDisabled, err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return nil, fmt.Errorf("%w: trailing rollback capabilities", ErrJournalDisabled)
	}
	metadata := state.CompatibilityMetadata{FormatVersion: state.CompatibilityFormatVersion,
		MinimumReader: state.OperationFormatVersion, MinimumWriter: state.OperationFormatVersion,
		MinimumRollbackEpoch: state.ReaderRollbackEpoch, MinimumRollbackRelease: candidate.Release}
	if err := state.CheckCompatibility(metadata, candidate, false); err != nil {
		return nil, err
	}
	return &JournalPermit{metadata: metadata, checked: true}, nil
}

type boundedJournalOutput struct {
	buffer    *bytes.Buffer
	remaining int
}

func (w *boundedJournalOutput) Write(p []byte) (int, error) {
	if len(p) > w.remaining {
		return 0, errors.New("rollback capability output exceeds limit")
	}
	w.remaining -= len(p)
	return w.buffer.Write(p)
}

// ConfiguredJournal performs startup/launcher preflight without writing state.
// Disabling the opt-in does not allow a legacy writer to ignore existing records.
func ConfiguredJournal(ctx context.Context, dataDir string) (*JournalPermit, error) {
	switch strings.TrimSpace(os.Getenv(EnvOperationJournal)) {
	case "", "0":
		return nil, Preflight(dataDir, state.ReaderCapabilities(), true)
	case "1":
		permit, err := AuthorizeJournal(ctx, os.Getenv(EnvRollbackGuardBinary), os.Getenv(EnvRollbackGuardSHA256))
		if err != nil {
			return nil, err
		}
		if err := Preflight(dataDir, WriterCapabilities(), true); err != nil {
			return nil, err
		}
		if existing, err := ReadCompatibility(dataDir); err != nil {
			return nil, err
		} else if existing != nil {
			if err := state.CheckCompatibility(*existing, state.BinaryCapabilities{ReaderVersion: permit.metadata.MinimumReader,
				RollbackEpoch: permit.metadata.MinimumRollbackEpoch, Release: permit.metadata.MinimumRollbackRelease}, false); err != nil {
				return nil, err
			}
		}
		return permit, nil
	default:
		return nil, fmt.Errorf("%s must be 0 or 1", EnvOperationJournal)
	}
}
