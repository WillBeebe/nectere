// Package leaseworker executes operator-defined local commands under a Nexum task lease.
package leaseworker

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"
)

const (
	ProfilesEnv = "NECTERE_WORKER_PROFILES"
	unitPrefix  = "nectere-lease-"
	unitSuffix  = ".service"
	unitHexLen  = 32
)

// ValidateUnit enforces the canonical transient service unit name format
// "nectere-lease-<32 lowercase hex>.service".
func ValidateUnit(unit string) error {
	if len(unit) != len(unitPrefix)+unitHexLen+len(unitSuffix) ||
		!strings.HasPrefix(unit, unitPrefix) ||
		!strings.HasSuffix(unit, unitSuffix) {
		return fmt.Errorf("invalid lease worker unit %q", unit)
	}
	hexPart := unit[len(unitPrefix) : len(unit)-len(unitSuffix)]
	for i := 0; i < len(hexPart); i++ {
		c := hexPart[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return fmt.Errorf("invalid lease worker unit %q", unit)
		}
	}
	return nil
}

// Spec comes from the operator's profile file. Command arguments are literal.
type Spec struct {
	Workspace      string   `json:"workspace"`
	Command        []string `json:"command"`
	WriteDirs      []string `json:"write_dirs"`
	MemoryBytes    int64    `json:"memory_bytes"`
	CPUPercent     int      `json:"cpu_percent"`
	TimeoutSeconds int      `json:"timeout_seconds"`
}

func (s Spec) Validate() error {
	if !filepath.IsAbs(s.Workspace) || filepath.Clean(s.Workspace) != s.Workspace || s.Workspace == "/" || strings.IndexByte(s.Workspace, 0) >= 0 {
		return errors.New("workspace must be a clean absolute directory below /")
	}
	if len(s.Command) == 0 || !path.IsAbs(s.Command[0]) || path.Clean(s.Command[0]) != s.Command[0] || s.Command[0] == "/" {
		return errors.New("command must start with an absolute executable path inside the sandbox")
	}
	for _, arg := range s.Command {
		if strings.IndexByte(arg, 0) >= 0 {
			return errors.New("command argument contains NUL")
		}
	}
	if s.MemoryBytes <= 0 || s.CPUPercent <= 0 {
		return errors.New("memory_bytes and cpu_percent must be positive")
	}
	const maxTimeout = (1<<63 - 1) / int64(time.Second)
	if s.TimeoutSeconds <= 0 || int64(s.TimeoutSeconds) > maxTimeout {
		return errors.New("timeout_seconds must be a positive representable duration")
	}
	for i, dir := range s.WriteDirs {
		if !filepath.IsLocal(dir) || dir == "." || filepath.Clean(dir) != dir || strings.IndexByte(dir, 0) >= 0 {
			return fmt.Errorf("write_dirs entry %q must be a clean relative subdirectory", dir)
		}
		for _, other := range s.WriteDirs[:i] {
			if within(dir, other) || within(other, dir) {
				return fmt.Errorf("overlapping write_dirs %q and %q", dir, other)
			}
		}
	}
	return nil
}

// Digest is the specification hash committed by the task claim. A versioned
// domain separates execution grants from other JSON objects used by Nexum.
func (s Spec) Digest(workspace string) string {
	s.Workspace = workspace
	b, _ := json.Marshal(s) // Spec consists exclusively of strings and integers.
	h := sha256.New()
	h.Write([]byte("nectere/lease-worker/v1\x00"))
	h.Write(b)
	return hex.EncodeToString(h.Sum(nil))
}

func within(root, candidate string) bool {
	return root == candidate || strings.HasPrefix(candidate, root+string(filepath.Separator))
}

func localWorkspace(raw string) (string, error) {
	if strings.HasPrefix(raw, "file:") {
		u, err := url.Parse(raw)
		if err != nil || u.Opaque != "" || (u.Host != "" && u.Host != "localhost") || u.User != nil || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" {
			return "", errors.New("expected local file URI for worker workspace")
		}
		raw = u.Path
	}
	if !filepath.IsAbs(raw) {
		return "", errors.New("worker workspace must be an absolute local directory")
	}
	canonical, err := filepath.EvalSymlinks(raw)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(canonical)
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", fmt.Errorf("workspace %q is not a directory", canonical)
	}
	return canonical, nil
}

// Resolve loads the named profile from the host's file. A submitted DAG can
// select a profile, but cannot override a grant or substitute another workspace.
func Resolve(name string, workspaceURIs []string) (Spec, string, error) {
	file := os.Getenv(ProfilesEnv)
	if !filepath.IsAbs(file) {
		return Spec{}, "", fmt.Errorf("local workers require %s to name an absolute profile file", ProfilesEnv)
	}
	file, err := filepath.EvalSymlinks(file)
	if err != nil {
		return Spec{}, "", err
	}
	if len(workspaceURIs) != 1 {
		return Spec{}, "", errors.New("local workers require exactly one workspace")
	}
	workspace, err := localWorkspace(workspaceURIs[0])
	if err != nil {
		return Spec{}, "", err
	}
	if within(workspace, file) {
		return Spec{}, "", errors.New("operator profiles must be stored outside the worker workspace")
	}
	f, err := os.Open(file)
	if err != nil {
		return Spec{}, "", err
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil {
		return Spec{}, "", err
	}
	if !stat.Mode().IsRegular() {
		return Spec{}, "", errors.New("expected a regular worker profile file")
	}
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	var profiles map[string]Spec
	if err := dec.Decode(&profiles); err != nil {
		return Spec{}, "", fmt.Errorf("invalid worker profiles: %w", err)
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return Spec{}, "", errors.New("unexpected data after worker profiles")
	}
	s, ok := profiles[name]
	if !ok {
		return Spec{}, "", fmt.Errorf("unknown worker profile %q", name)
	}
	if err := s.Validate(); err != nil {
		return Spec{}, "", fmt.Errorf("worker profile %q: %w", name, err)
	}
	if s.Workspace != workspace {
		return Spec{}, "", fmt.Errorf("workspace does not match worker profile %q", name)
	}
	return s, workspace, nil
}
