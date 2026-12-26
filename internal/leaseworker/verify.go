package leaseworker

import (
	"errors"
	"fmt"
	"math/bits"
	"path"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	maxTasks                 = 64
	sandboxGoModCacheMount   = "/go/pkg/mod"
	sandboxGoBuildCacheMount = "/gocache"
	sandboxFariWireMount     = "/fari-wire"
)

// verifyCgroupValues checks a single unified cgroup v2 line from /proc/self/cgroup
// and the effective kernel controller files read via readFile(relName).
func verifyCgroupValues(cgroupData, unit string, spec Spec, readFile func(string) ([]byte, error)) error {
	if err := ValidateUnit(unit); err != nil {
		return err
	}
	trimmed := strings.TrimSpace(cgroupData)
	if strings.ContainsAny(trimmed, "\n\r") {
		return errors.New("lease worker requires unified cgroup v2 hierarchy")
	}
	cgPath, ok := strings.CutPrefix(trimmed, "0::")
	if !ok || !path.IsAbs(cgPath) || path.Clean(cgPath) != cgPath || path.Base(cgPath) != unit {
		return errors.New("lease worker requires its own cgroup v2 systemd service")
	}
	if spec.MemoryBytes <= 0 || spec.CPUPercent <= 0 {
		return errors.New("invalid worker resource limits")
	}
	for _, check := range []struct {
		name    string
		wantVal int64
	}{
		{name: "memory.max", wantVal: spec.MemoryBytes},
		{name: "memory.swap.max", wantVal: 0},
		{name: "pids.max", wantVal: maxTasks},
	} {
		data, err := readFile(check.name)
		if err != nil {
			return err
		}
		value, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
		if err != nil || value != check.wantVal {
			return fmt.Errorf("unavailable or mismatched cgroup limit %s", check.name)
		}
	}
	data, err := readFile("cpu.max")
	if err != nil {
		return err
	}
	fields := strings.Fields(string(data))
	if len(fields) != 2 {
		return errors.New("unavailable or mismatched cgroup CPU quota")
	}
	quota, err1 := strconv.ParseInt(fields[0], 10, 64)
	period, err2 := strconv.ParseInt(fields[1], 10, 64)
	if err1 != nil || err2 != nil || quota <= 0 || period <= 0 {
		return errors.New("unavailable or mismatched cgroup CPU quota")
	}
	// Overflow-safe exact equality check: quota * 100 == CPUPercent * period.
	lhsHi, lhsLo := bits.Mul64(uint64(quota), 100)
	rhsHi, rhsLo := bits.Mul64(uint64(spec.CPUPercent), uint64(period))
	if lhsHi != rhsHi || lhsLo != rhsLo {
		return errors.New("unavailable or mismatched cgroup CPU quota")
	}
	return nil
}

type mountEntry struct {
	mountPoint   string
	mountOptions map[string]bool
	fsType       string
	superOptions map[string]bool
}

// verifySandboxMountInfo validates /proc/self/mountinfo captured from inside
// the bubblewrap sandbox during the harmless Linux profile probe.
func verifySandboxMountInfo(mountinfo string, writeDirs []string) error {
	return verifySandboxMountInfoForSpec(mountinfo, Spec{WriteDirs: writeDirs})
}

func verifySandboxMountInfoForSpec(mountinfo string, spec Spec) error {
	if err := spec.validateWorkspaceScopes(); err != nil {
		return err
	}
	if strings.TrimSpace(mountinfo) == "" {
		return errors.New("sandbox probe returned empty mountinfo")
	}
	if strings.HasSuffix(mountinfo, "[output truncated]") {
		return errors.New("sandbox probe mountinfo output was truncated")
	}
	mounts := make(map[string]mountEntry)
	for _, rawLine := range strings.Split(mountinfo, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		entry, err := parseMountInfoLine(line)
		if err != nil {
			return err
		}
		if _, dup := mounts[entry.mountPoint]; dup && spec.WorkspaceScopes != nil && within("/workspace", entry.mountPoint) {
			return fmt.Errorf("sandbox has duplicate workspace mount %q", entry.mountPoint)
		}
		mounts[entry.mountPoint] = entry
	}
	if len(mounts) == 0 {
		return errors.New("sandbox probe returned no mount entries")
	}

	// 1. Root filesystem must be read-only.
	rootEntry, ok := mounts["/"]
	if !ok || !rootEntry.isReadOnly() {
		return errors.New("sandbox root mount / is not read-only")
	}
	// A narrow workspace has a read-only tmpfs root. A full-root grant
	// specifies its own access mode and is checked with the other scopes.
	wsEntry, ok := mounts["/workspace"]
	if !ok || (spec.WorkspaceScopes == nil && !wsEntry.isReadOnly()) {
		return errors.New("sandbox /workspace mount is missing or not read-only")
	}
	if spec.blankWorkspace() && (wsEntry.fsType != "tmpfs" || !wsEntry.isReadOnly()) {
		return errors.New("sandbox /workspace must be a read-only tmpfs for narrow scopes")
	}
	// 3. /proc must be procfs and /tmp must be rw tmpfs.
	procEntry, ok := mounts["/proc"]
	if !ok || procEntry.fsType != "proc" {
		return errors.New("sandbox /proc mount is missing or invalid")
	}
	tmpEntry, ok := mounts["/tmp"]
	if !ok || tmpEntry.fsType != "tmpfs" || !tmpEntry.isReadWrite() {
		return errors.New("sandbox /tmp tmpfs mount is missing or not read-write")
	}

	// 4. Every declared write_dir must be explicitly mounted rw (both VFS and superblock).
	allowed := make(map[string]bool)
	for _, rel := range spec.WriteDirs {
		target := path.Join("/workspace", filepath.ToSlash(rel))
		entry, ok := mounts[target]
		if !ok || !entry.isReadWrite() {
			return fmt.Errorf("sandbox write grant mount %q is missing or not read-write", target)
		}
		allowed[target] = true
	}
	if spec.WorkspaceScopes != nil {
		for _, scope := range *spec.WorkspaceScopes {
			target := spec.sandboxPath(scope)
			entry, ok := mounts[target]
			writable := scope.Access == "read_write"
			if !ok || (writable && !entry.isReadWrite()) || (!writable && !entry.isReadOnly()) {
				return fmt.Errorf("sandbox workspace scope %q is missing or has incorrect access", target)
			}
			allowed[target] = true
		}
	}

	// 5. Reject leaked host hierarchies, writable system mounts, or unapproved
	// writable mounts under /workspace. Also verify optional Go cache mounts.
	if spec.GoModCacheDir != "" {
		entry, ok := mounts[sandboxGoModCacheMount]
		if !ok || !entry.isReadOnly() {
			return fmt.Errorf("sandbox Go module cache mount %q is missing or not read-only", sandboxGoModCacheMount)
		}
	} else if _, leaked := mounts[sandboxGoModCacheMount]; leaked {
		return fmt.Errorf("sandbox exposes unexpected Go module cache mount %q", sandboxGoModCacheMount)
	}
	if spec.GoBuildCacheDir != "" {
		entry, ok := mounts[sandboxGoBuildCacheMount]
		if !ok || !entry.isReadWrite() {
			return fmt.Errorf("sandbox Go build cache mount %q is missing or not read-write", sandboxGoBuildCacheMount)
		}
	} else if _, leaked := mounts[sandboxGoBuildCacheMount]; leaked {
		return fmt.Errorf("sandbox exposes unexpected Go build cache mount %q", sandboxGoBuildCacheMount)
	}
	if spec.FariWireDir != "" {
		entry, ok := mounts[sandboxFariWireMount]
		if !ok || !entry.isReadOnly() {
			return fmt.Errorf("sandbox FARI_WIRE mount %q is missing or not read-only", sandboxFariWireMount)
		}
	} else if _, leaked := mounts[sandboxFariWireMount]; leaked {
		return fmt.Errorf("sandbox exposes unexpected FARI_WIRE mount %q", sandboxFariWireMount)
	}
	forbiddenPrefixes := []string{"/home", "/root", "/etc", "/var", "/run", "/sys"}
	roSystemPaths := map[string]bool{
		"/usr/bin": true, "/usr/lib": true, "/usr/lib64": true,
		"/usr/include": true, "/usr/share": true,
		"/bin": true, "/lib": true, "/lib64": true,
	}
	for mp, entry := range mounts {
		for _, prefix := range forbiddenPrefixes {
			if mp == prefix || strings.HasPrefix(mp, prefix+"/") {
				return fmt.Errorf("sandbox exposes forbidden host mount %q", mp)
			}
		}
		if roSystemPaths[mp] && !entry.isReadOnly() {
			return fmt.Errorf("sandbox system mount %q is not read-only", mp)
		}
		if strings.HasPrefix(mp, "/workspace/") && !allowed[mp] && (spec.WorkspaceScopes != nil || !entry.isReadOnly()) {
			return fmt.Errorf("sandbox exposes unexpected workspace mount %q", mp)
		}
	}
	return nil
}

func (m mountEntry) isReadOnly() bool {
	return m.mountOptions["ro"] && !m.mountOptions["rw"]
}

func (m mountEntry) isReadWrite() bool {
	return m.mountOptions["rw"] && !m.mountOptions["ro"] &&
		m.superOptions["rw"] && !m.superOptions["ro"]
}

func parseMountInfoLine(line string) (mountEntry, error) {
	fields := strings.Fields(line)
	sep := -1
	for i, f := range fields {
		if f == "-" {
			sep = i
			break
		}
	}
	if sep < 6 || sep+3 >= len(fields) {
		return mountEntry{}, fmt.Errorf("malformed mountinfo line: %q", line)
	}
	mp, err := unescapeMountPath(fields[4])
	if err != nil || !path.IsAbs(mp) {
		return mountEntry{}, fmt.Errorf("invalid mountinfo path %q", fields[4])
	}
	return mountEntry{
		mountPoint:   path.Clean(mp),
		mountOptions: splitMountOpts(fields[5]),
		fsType:       fields[sep+1],
		superOptions: splitMountOpts(fields[sep+3]),
	}, nil
}

func splitMountOpts(raw string) map[string]bool {
	opts := make(map[string]bool)
	for _, part := range strings.Split(raw, ",") {
		if part != "" {
			opts[part] = true
		}
	}
	return opts
}

func unescapeMountPath(s string) (string, error) {
	if !strings.ContainsRune(s, '\\') {
		return s, nil
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' {
			if i+3 >= len(s) {
				return "", errors.New("truncated octal escape")
			}
			v, err := strconv.ParseUint(s[i+1:i+4], 8, 8)
			if err != nil {
				return "", err
			}
			b.WriteByte(byte(v))
			i += 3
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String(), nil
}

// systemdUnitStatus holds parsed properties from `systemctl --user show`.
type systemdUnitStatus struct {
	LoadState    string
	ActiveState  string
	SubState     string
	ControlGroup string
	MainPID      string
	ExecMainPID  string
}

func parseSystemdShow(out string) (systemdUnitStatus, error) {
	var st systemdUnitStatus
	var hasLoad, hasActive, hasSub, hasCG, hasMainPID bool
	for _, rawLine := range strings.Split(out, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			return systemdUnitStatus{}, fmt.Errorf("malformed systemctl show line: %q", line)
		}
		switch k {
		case "LoadState":
			st.LoadState = v
			hasLoad = true
		case "ActiveState":
			st.ActiveState = v
			hasActive = true
		case "SubState":
			st.SubState = v
			hasSub = true
		case "ControlGroup":
			st.ControlGroup = v
			hasCG = true
		case "MainPID":
			st.MainPID = v
			hasMainPID = true
		case "ExecMainPID":
			st.ExecMainPID = v
		}
	}
	if !hasLoad || !hasActive || !hasSub || !hasCG || !hasMainPID ||
		st.LoadState == "" || st.ActiveState == "" || st.SubState == "" || st.MainPID == "" {
		return systemdUnitStatus{}, errors.New("incomplete systemctl show output")
	}
	pid, err := strconv.ParseInt(st.MainPID, 10, 64)
	if err != nil || pid < 0 {
		return systemdUnitStatus{}, fmt.Errorf("invalid systemctl MainPID %q", st.MainPID)
	}
	return st, nil
}

// systemdUnitInactive returns true iff systemd's own unit metadata explicitly
// shows MainPID=0 and an inactive/dead or failed state.
func systemdUnitInactive(st systemdUnitStatus) bool {
	if len(st.MainPID) > 2048 || len(st.LoadState) > 2048 || len(st.ActiveState) > 2048 || len(st.SubState) > 2048 {
		return false
	}
	if !isPrintableASCIIUnit(st.MainPID) || !isPrintableASCIIUnit(st.LoadState) || !isPrintableASCIIUnit(st.ActiveState) || !isPrintableASCIIUnit(st.SubState) {
		return false
	}
	in := DefaultDecideSystemdUnitInactiveInput()
	in.MainPid = st.MainPID
	in.LoadState = st.LoadState
	in.ActiveState = st.ActiveState
	in.SubState = st.SubState
	res, err := DecideSystemdUnitInactive(in)
	return err == nil && res == "yes"
}

func isPrintableASCIIUnit(s string) bool {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] > 0x7e {
			return false
		}
	}
	return true
}

// cgroupEmpty returns true iff cgroup.events reports "populated 0" and
// cgroup.procs contains no PIDs.
func cgroupEmpty(eventsData, procsData string) bool {
	if strings.TrimSpace(procsData) != "" {
		return false
	}
	for _, line := range strings.Split(eventsData, "\n") {
		if strings.TrimSpace(line) == "populated 0" {
			return true
		}
	}
	return false
}

// sandboxCommandAllowed checks whether an executable path is inside one of the
// directories mounted by bubblewrap into the sandbox.
func sandboxCommandAllowed(exe string) bool {
	if !path.IsAbs(exe) || path.Clean(exe) != exe {
		return false
	}
	for _, prefix := range []string{"/usr/bin/", "/usr/lib/", "/usr/lib64/", "/bin/", "/lib/", "/lib64/", "/workspace/"} {
		if strings.HasPrefix(exe, prefix) {
			return true
		}
	}
	return false
}
