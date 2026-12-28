// Package leaseworker executes operator-defined local commands under a Nexum task lease.
package leaseworker

import (
	"crypto/rand"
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
	"strconv"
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

// AcceleratorSpec declares optional discrete accelerator requirements for a profile.
type AcceleratorSpec struct {
	Model      string `json:"model,omitempty"`
	Count      int64  `json:"count"`
	MinVRAMMiB int64  `json:"min_vram_mib,omitempty"`
}

// RuntimeGrant carries launcher-only identifiers bound to an admitted reservation
// (never loaded from the operator profile file or caller-supplied YAML).
type RuntimeGrant struct {
	Unit           string
	VisibleDevices []int64
}

// Spec comes from the operator's profile file. Command arguments are literal.
type Spec struct {
	Workspace       string            `json:"workspace"`
	Command         []string          `json:"command"`
	WriteDirs       []string          `json:"write_dirs"`
	WorkspaceScopes *[]WorkspaceScope `json:"workspace_scopes,omitempty"`
	MemoryBytes     int64             `json:"memory_bytes"`
	CPUPercent      int               `json:"cpu_percent"`
	TimeoutSeconds  int               `json:"timeout_seconds"`
	Accelerators    []AcceleratorSpec `json:"accelerators,omitempty"`
	MaxOpenFiles    uint64            `json:"max_open_files,omitempty"`
	Env             map[string]string `json:"env,omitempty"`
	GoModCacheDir   string            `json:"go_mod_cache_dir,omitempty"`
	GoBuildCacheDir string            `json:"go_build_cache_dir,omitempty"`
	FariWireDir     string            `json:"fari_wire_dir,omitempty"`
}

func (s Spec) hasWriteGrant() bool {
	if s.WorkspaceScopes == nil {
		return len(s.WriteDirs) > 0
	}
	for _, sc := range *s.WorkspaceScopes {
		if sc.Access == "read_write" {
			return true
		}
	}
	return false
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
	if err := s.validateWorkspaceScopes(); err != nil {
		return err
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
	seenModels := make(map[string]struct{}, len(s.Accelerators))
	var totalAccel int64
	for i, a := range s.Accelerators {
		if a.Model != strings.TrimSpace(a.Model) || strings.IndexByte(a.Model, 0) >= 0 {
			return fmt.Errorf("accelerators[%d].model must not have padding or NUL", i)
		}
		if a.Count <= 0 {
			return fmt.Errorf("accelerators[%d].count must be positive", i)
		}
		if a.MinVRAMMiB < 0 {
			return fmt.Errorf("accelerators[%d].min_vram_mib must be non-negative", i)
		}
		if a.Count > (1<<63-1)-totalAccel {
			return errors.New("accelerator count sum overflows")
		}
		totalAccel += a.Count
		if a.Model != "" {
			if _, dup := seenModels[a.Model]; dup {
				return fmt.Errorf("duplicate accelerator model %q", a.Model)
			}
			seenModels[a.Model] = struct{}{}
		}
	}
	for k, v := range s.Env {
		if err := validateSpecEnvEntry(k, v); err != nil {
			return err
		}
		if strings.ToUpper(k) == "FARI_WIRE" {
			if s.FariWireDir != "" {
				return errors.New("fari_wire_dir cannot be combined with explicit FARI_WIRE env override")
			}
			for _, rel := range s.WriteDirs {
				writeMount := path.Join("/workspace", filepath.ToSlash(rel))
				if posixWithin(writeMount, v) || posixWithin(v, writeMount) {
					return fmt.Errorf("sandbox env %q (%q) must not overlap writable write_dirs entry %q", k, v, rel)
				}
			}
			if s.WorkspaceScopes != nil {
				for _, sc := range *s.WorkspaceScopes {
					if sc.Access != "read_write" {
						continue
					}
					writeMount := s.sandboxPath(sc)
					if posixWithin(writeMount, v) || posixWithin(v, writeMount) {
						return fmt.Errorf("sandbox env %q (%q) must not overlap writable workspace scope %q", k, v, sc.Path)
					}
				}
			}
		}
	}
	if err := s.validateCacheDir("go_mod_cache_dir", s.GoModCacheDir); err != nil {
		return err
	}
	if err := s.validateCacheDir("go_build_cache_dir", s.GoBuildCacheDir); err != nil {
		return err
	}
	if err := s.validateCacheDir("fari_wire_dir", s.FariWireDir); err != nil {
		return err
	}
	if s.GoModCacheDir != "" && s.GoBuildCacheDir != "" {
		if within(s.GoModCacheDir, s.GoBuildCacheDir) || within(s.GoBuildCacheDir, s.GoModCacheDir) {
			return errors.New("go_mod_cache_dir and go_build_cache_dir must not overlap")
		}
	}
	if s.FariWireDir != "" {
		if s.GoModCacheDir != "" && (within(s.FariWireDir, s.GoModCacheDir) || within(s.GoModCacheDir, s.FariWireDir)) {
			return errors.New("fari_wire_dir and go_mod_cache_dir must not overlap")
		}
		if s.GoBuildCacheDir != "" && (within(s.FariWireDir, s.GoBuildCacheDir) || within(s.GoBuildCacheDir, s.FariWireDir)) {
			return errors.New("fari_wire_dir and go_build_cache_dir must not overlap")
		}
	}
	return nil
}

func (s Spec) validateCacheDir(field, dir string) error {
	if dir == "" {
		return nil
	}
	if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir || dir == "/" || strings.IndexByte(dir, 0) >= 0 {
		return fmt.Errorf("%s must be a clean absolute directory below /", field)
	}
	for i := 0; i < len(dir); i++ {
		if dir[i] < 0x20 || dir[i] == 0x7f {
			return fmt.Errorf("%s contains control character", field)
		}
	}
	if within(s.Workspace, dir) || within(dir, s.Workspace) {
		return fmt.Errorf("%s must not overlap workspace", field)
	}
	for _, runtime := range runtimePaths {
		if within(runtime, dir) || within(dir, runtime) {
			return fmt.Errorf("%s must not overlap runtime mount %q", field, runtime)
		}
	}
	return nil
}

func validateSpecEnvEntry(k, v string) error {
	if k == "" || strings.IndexByte(v, 0) >= 0 {
		return fmt.Errorf("invalid sandbox env entry %q", k)
	}
	for i := 0; i < len(k); i++ {
		c := k[i]
		valid := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_' || (i > 0 && c >= '0' && c <= '9')
		if !valid {
			return fmt.Errorf("invalid sandbox env key %q", k)
		}
	}
	upper := strings.ToUpper(k)
	switch upper {
	case "GOPROXY":
		if v != "off" {
			return fmt.Errorf("sandbox env %q only permits \"off\"", k)
		}
		return nil
	case "GOENV":
		if v != "off" {
			return fmt.Errorf("sandbox env %q only permits \"off\"", k)
		}
		return nil
	case "GOTOOLCHAIN":
		if v != "local" {
			return fmt.Errorf("sandbox env %q only permits \"local\"", k)
		}
		return nil
	case "FARI_WIRE":
		for i := 0; i < len(v); i++ {
			if v[i] < 0x20 || v[i] == 0x7f {
				return fmt.Errorf("invalid sandbox env %q control character", k)
			}
		}
		if !path.IsAbs(v) || path.Clean(v) != v || (v != "/workspace" && !strings.HasPrefix(v, "/workspace/")) {
			return fmt.Errorf("sandbox env %q only permits clean /workspace paths directly", k)
		}
		return nil
	case "PATH", "HOME", "TMPDIR", "LANG", "CUDA_VISIBLE_DEVICES",
		"GOCACHE", "GOMODCACHE", "GOPATH", "GOROOT",
		"BASH_ENV", "ENV", "IFS", "CDPATH", "SHELLOPTS", "BASHOPTS", "PS4", "ZDOTDIR", "SHELL",
		"CC", "CXX", "FC", "AR", "AS", "LD", "PKG_CONFIG", "SWIG",
		"GOSUMDB", "GONOSUMDB", "GONOSUMCHECK", "GOINSECURE",
		"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY",
		"NODE_OPTIONS", "MAKE", "MAKEFLAGS", "MFLAGS", "GNUMAKEFLAGS", "MAKEFILES",
		"PERL5OPT", "RUBYOPT", "JAVA_TOOL_OPTIONS", "_JAVA_OPTIONS", "DOTNET_STARTUP_HOOKS":
		return fmt.Errorf("sandbox env key %q is forbidden", k)
	}
	for _, prefix := range []string{"LD_", "DYLD_", "GIT_", "CGO_", "PYTHON", "RUSTC", "CARGO_", "NPM_CONFIG_"} {
		if strings.HasPrefix(upper, prefix) {
			return fmt.Errorf("sandbox env key %q is forbidden", k)
		}
	}
	return nil
}

// NewUnitName returns a fresh transient systemd user unit name for a lease worker.
func NewUnitName() (string, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return "", err
	}
	return unitPrefix + hex.EncodeToString(nonce[:]) + unitSuffix, nil
}

func formatVisibleDevices(spec Spec, devices []int64) (string, error) {
	if len(devices) == 0 {
		return "", nil
	}
	if len(spec.Accelerators) == 0 {
		return "", errors.New("visible_devices provided for profile without accelerators")
	}
	var want int64
	for _, a := range spec.Accelerators {
		want += a.Count
	}
	if int64(len(devices)) != want {
		return "", fmt.Errorf("visible_devices count %d does not match requested accelerators %d", len(devices), want)
	}
	seen := make(map[int64]struct{}, len(devices))
	parts := make([]string, len(devices))
	for i, id := range devices {
		if id < 0 {
			return "", fmt.Errorf("visible_devices contains negative index %d", id)
		}
		if _, dup := seen[id]; dup {
			return "", fmt.Errorf("visible_devices contains duplicate index %d", id)
		}
		seen[id] = struct{}{}
		parts[i] = strconv.FormatInt(id, 10)
	}
	return strings.Join(parts, ","), nil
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

func posixWithin(root, candidate string) bool {
	return root == candidate || strings.HasPrefix(candidate, root+"/")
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
