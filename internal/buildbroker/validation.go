package buildbroker

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
)

var allowedCommands = map[string]struct{}{
	"go":          {},
	"make":        {},
	"antigravity": {},
	"python3":     {},
	"npm":         {},
	"pytest":      {},
	"cargo":       {},
}

var forbiddenEnvKeys = map[string]struct{}{
	// Dynamic linker / loader hijack.
	"LD_PRELOAD":                 {},
	"LD_AUDIT":                   {},
	"LD_LIBRARY_PATH":            {},
	"LD_DEBUG":                   {},
	"LD_PROFILE":                 {},
	"DYLD_INSERT_LIBRARIES":      {},
	"DYLD_LIBRARY_PATH":          {},
	"DYLD_FRAMEWORK_PATH":        {},
	"DYLD_FALLBACK_LIBRARY_PATH": {},
	// Shell startup / interpolation hijack.
	"BASH_ENV":  {},
	"ENV":       {},
	"IFS":       {},
	"CDPATH":    {},
	"SHELLOPTS": {},
	"BASHOPTS":  {},
	"PS4":       {},
	"ZDOTDIR":   {},
	"SHELL":     {},
	// Go toolchain / cgo / config-file bypasses.
	"GOENV":              {},
	"GOTOOLCHAIN":        {},
	"GOPROXY":            {},
	"GOSUMDB":            {},
	"GONOSUMDB":          {},
	"GONOSUMCHECK":       {},
	"GOINSECURE":         {},
	"GOROOT":             {},
	"CC":                 {},
	"CXX":                {},
	"FC":                 {},
	"AR":                 {},
	"AS":                 {},
	"LD":                 {},
	"PKG_CONFIG":         {},
	"SWIG":               {},
	"CGO_CFLAGS":         {},
	"CGO_CXXFLAGS":       {},
	"CGO_CPPFLAGS":       {},
	"CGO_FFLAGS":         {},
	"CGO_LDFLAGS":        {},
	"CGO_CFLAGS_ALLOW":   {},
	"CGO_CXXFLAGS_ALLOW": {},
	"CGO_LDFLAGS_ALLOW":  {},
	// Node / npm / Python / pytest / Rust / Make / Git code-exec env vectors.
	"NODE_OPTIONS":              {},
	"NPM_CONFIG_SCRIPT_SHELL":   {},
	"NPM_CONFIG_ONLOAD_SCRIPT":  {},
	"NPM_CONFIG_PREFIX":         {},
	"NPM_EXECPATH":              {},
	"PYTHONSTARTUP":             {},
	"PYTHONPATH":                {},
	"PYTHONHOME":                {},
	"PYTHONUSERBASE":            {},
	"PYTHONEXECUTABLE":          {},
	"PYTEST_ADDOPTS":            {},
	"PYTEST_PLUGINS":            {},
	"RUSTC_WRAPPER":             {},
	"RUSTC_WORKSPACE_WRAPPER":   {},
	"RUSTC":                     {},
	"RUSTFLAGS":                 {},
	"CARGO_ENCODED_RUSTFLAGS":   {},
	"CARGO_BUILD_RUSTC":         {},
	"CARGO_BUILD_RUSTFLAGS":     {},
	"CARGO_BUILD_RUSTDOC":       {},
	"CARGO_BUILD_RUSTDOCFLAGS":  {},
	"CARGO_BUILD_RUSTC_WRAPPER": {},
	"CARGO_HOME":                {},
	"MAKE":                      {},
	"MAKEFLAGS":                 {},
	"MFLAGS":                    {},
	"GNUMAKEFLAGS":              {},
	"MAKEFILES":                 {},
	"PERL5OPT":                  {},
	"RUBYOPT":                   {},
	"JAVA_TOOL_OPTIONS":         {},
	"_JAVA_OPTIONS":             {},
	"DOTNET_STARTUP_HOOKS":      {},
	"GIT_EXTERNAL_DIFF":         {},
	"GIT_EXEC_PATH":             {},
	"GIT_SSH":                   {},
	"GIT_SSH_COMMAND":           {},
	"GIT_ASKPASS":               {},
	"GIT_PROXY_COMMAND":         {},
	"GIT_CONFIG":                {},
	"GIT_CONFIG_GLOBAL":         {},
	"GIT_CONFIG_SYSTEM":         {},
	"GIT_CONFIG_PARAMETERS":     {},
	"GIT_CONFIG_COUNT":          {},
	"GIT_TEMPLATE_DIR":          {},
}

func isSafeGoOfflineEnv(upper, val string) bool {
	return (upper == "GOPROXY" && val == "off") ||
		(upper == "GOENV" && val == "off") ||
		(upper == "GOTOOLCHAIN" && val == "local")
}

func isForbiddenEnvKey(upper string) bool {
	if _, banned := forbiddenEnvKeys[upper]; banned {
		return true
	}
	if strings.HasPrefix(upper, "GIT_") {
		return true
	}
	if strings.HasPrefix(upper, "CGO_") && upper != "CGO_ENABLED" {
		return true
	}
	if strings.HasPrefix(upper, "CARGO_TARGET_") && (strings.HasSuffix(upper, "_RUNNER") || strings.HasSuffix(upper, "_LINKER") || strings.HasSuffix(upper, "_RUSTFLAGS")) {
		return true
	}
	if strings.HasPrefix(upper, "NPM_CONFIG_") && (strings.Contains(upper, "SCRIPT") || strings.Contains(upper, "SHELL") || strings.Contains(upper, "CONFIG")) {
		return true
	}
	return false
}

var trackedSubsetEnvKeys = []string{
	"GOMAXPROCS",
	"GOCACHE",
	"GOENV",
	"GOPROXY",
	"GOOS",
	"GOARCH",
	"CGO_ENABLED",
	"GOFLAGS",
	"GOWORK",
	"GOMODCACHE",
	"GOTOOLCHAIN",
	"VIRTUAL_ENV",
	"NODE_ENV",
	"CARGO_TARGET_DIR",
}

// IsAllowedCommand reports whether exe is an exact bare allowlisted command name.
func IsAllowedCommand(exe string) bool {
	if exe == "" || strings.ContainsAny(exe, "/\\") || strings.Contains(exe, "..") {
		return false
	}
	_, ok := allowedCommands[exe]
	return ok
}

func resolveHomeDir(explicit string) (string, error) {
	raw := strings.TrimSpace(explicit)
	if raw == "" {
		var err error
		raw, err = os.UserHomeDir()
		if err != nil || strings.TrimSpace(raw) == "" {
			raw = strings.TrimSpace(os.Getenv("HOME"))
		}
	}
	if raw == "" {
		return "", fmt.Errorf("%w: unable to resolve HOME directory", ErrForbiddenEnv)
	}
	if hasDotDotSegment(raw) {
		return "", fmt.Errorf("%w: HOME directory contains path traversal: %q", ErrPathTraversal, raw)
	}
	abs, err := filepath.Abs(raw)
	if err != nil {
		return "", fmt.Errorf("%w: invalid HOME directory %q: %v", ErrForbiddenEnv, raw, err)
	}
	return filepath.Clean(abs), nil
}

func validateGoCachePath(homeDir, raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", fmt.Errorf("%w: GOCACHE cannot be empty", ErrForbiddenEnv)
	}
	if strings.IndexByte(raw, 0) >= 0 {
		return "", fmt.Errorf("%w: GOCACHE contains NUL byte", ErrForbiddenEnv)
	}
	if hasDotDotSegment(raw) {
		return "", fmt.Errorf("%w: GOCACHE contains path traversal: %q", ErrPathTraversal, raw)
	}
	if !filepath.IsAbs(raw) {
		return "", fmt.Errorf("%w: GOCACHE must be an absolute path inside HOME (%s): %q", ErrForbiddenEnv, homeDir, raw)
	}
	clean := filepath.Clean(raw)
	if strings.HasPrefix(clean, "/tmp/go-build") || strings.HasPrefix(clean, "/var/tmp/go-build") {
		return "", fmt.Errorf("%w: /tmp/go-build* is prohibited for GOCACHE (%q)", ErrForbiddenEnv, clean)
	}
	rel, err := filepath.Rel(homeDir, clean)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: GOCACHE %q must reside strictly inside HOME %q", ErrForbiddenEnv, clean, homeDir)
	}
	evalHome, hErr := evalPathWithMissingLeaf(homeDir)
	if hErr != nil {
		return "", fmt.Errorf("%w: invalid HOME symlink %q: %v", ErrPathTraversal, homeDir, hErr)
	}
	evalClean, cErr := evalPathWithMissingLeaf(clean)
	if cErr != nil {
		return "", fmt.Errorf("%w: invalid GOCACHE symlink %q: %v", ErrPathTraversal, clean, cErr)
	}
	if strings.HasPrefix(evalClean, "/tmp/go-build") || strings.HasPrefix(evalClean, "/var/tmp/go-build") {
		return "", fmt.Errorf("%w: GOCACHE symlink target %q resolves to /tmp/go-build*", ErrForbiddenEnv, evalClean)
	}
	evalRel, evalErr := filepath.Rel(evalHome, evalClean)
	if evalErr != nil || evalRel == "." || evalRel == ".." || strings.HasPrefix(evalRel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: GOCACHE target %q escapes HOME %q", ErrForbiddenEnv, evalClean, evalHome)
	}
	return clean, nil
}

func validateWorkspaceDir(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("%w: workspace_dir is required", ErrInvalidCommand)
	}
	if strings.IndexByte(trimmed, 0) >= 0 {
		return "", fmt.Errorf("%w: workspace_dir contains NUL byte", ErrPathTraversal)
	}
	if hasDotDotSegment(trimmed) {
		return "", fmt.Errorf("%w: workspace_dir contains traversal: %q", ErrPathTraversal, raw)
	}
	abs, err := filepath.Abs(trimmed)
	if err != nil {
		return "", fmt.Errorf("%w: invalid workspace_dir %q: %v", ErrInvalidCommand, raw, err)
	}
	clean := filepath.Clean(abs)
	info, err := os.Stat(clean)
	if err != nil {
		return "", fmt.Errorf("%w: stat workspace_dir %q: %v", ErrInvalidCommand, clean, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("%w: workspace_dir %q is not a directory", ErrInvalidCommand, clean)
	}
	return clean, nil
}

func hasDotDotSegment(raw string) bool {
	if raw == ".." {
		return true
	}
	parts := strings.FieldsFunc(raw, func(r rune) bool {
		return r == '/' || r == '\\'
	})
	return slices.Contains(parts, "..")
}

func validateArgTraversal(wsDir, arg string) error {
	checkVal := func(v string) error {
		if hasDotDotSegment(v) {
			return fmt.Errorf("%w: traversal segment '..' rejected in %q", ErrPathTraversal, arg)
		}
		return nil
	}
	if err := checkVal(arg); err != nil {
		return err
	}
	if eq := strings.IndexByte(arg, '='); eq >= 0 {
		val := arg[eq+1:]
		if err := checkVal(val); err != nil {
			return err
		}
		flag := strings.TrimSpace(arg[:eq])
		if flag == "-C" || strings.EqualFold(flag, "--directory") || strings.EqualFold(flag, "--manifest-path") {
			if err := ensureInsideWorkspace(wsDir, val); err != nil {
				return err
			}
		}
	}
	return nil
}

func evalPathWithMissingLeaf(p string) (string, error) {
	clean := filepath.Clean(p)
	for depth := 0; depth < 32; depth++ {
		if resolved, err := filepath.EvalSymlinks(clean); err == nil {
			return resolved, nil
		}
		var tail []string
		cur := clean
		followedLink := false
		for {
			if resolved, err := filepath.EvalSymlinks(cur); err == nil {
				for i := len(tail) - 1; i >= 0; i-- {
					resolved = filepath.Join(resolved, tail[i])
				}
				return resolved, nil
			}
			if info, lErr := os.Lstat(cur); lErr == nil && info.Mode()&os.ModeSymlink != 0 {
				if target, rErr := os.Readlink(cur); rErr == nil {
					if !filepath.IsAbs(target) {
						target = filepath.Join(filepath.Dir(cur), target)
					}
					for i := len(tail) - 1; i >= 0; i-- {
						target = filepath.Join(target, tail[i])
					}
					clean = filepath.Clean(target)
					followedLink = true
					break
				}
			}
			parent := filepath.Dir(cur)
			if parent == cur {
				return clean, nil
			}
			tail = append(tail, filepath.Base(cur))
			cur = parent
		}
		if !followedLink {
			return clean, nil
		}
	}
	return "", errors.New("symlink resolution depth exceeded")
}

func ensureInsideWorkspace(wsDir, target string) error {
	target = strings.TrimSpace(target)
	if target == "" {
		return fmt.Errorf("%w: empty directory flag target", ErrPathTraversal)
	}
	if hasDotDotSegment(target) {
		return fmt.Errorf("%w: traversal in directory target %q", ErrPathTraversal, target)
	}
	resolved := target
	if !filepath.IsAbs(resolved) {
		resolved = filepath.Join(wsDir, resolved)
	}
	clean := filepath.Clean(resolved)
	rel, err := filepath.Rel(wsDir, clean)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("%w: path %q escapes workspace %q", ErrPathTraversal, target, wsDir)
	}
	evalWS, wErr := evalPathWithMissingLeaf(wsDir)
	if wErr != nil {
		return fmt.Errorf("%w: invalid workspace symlink %q: %v", ErrPathTraversal, wsDir, wErr)
	}
	evalTarget, tErr := evalPathWithMissingLeaf(clean)
	if tErr != nil {
		return fmt.Errorf("%w: invalid target symlink %q: %v", ErrPathTraversal, target, tErr)
	}
	evalRel, evalErr := filepath.Rel(evalWS, evalTarget)
	if evalErr != nil || evalRel == ".." || strings.HasPrefix(evalRel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("%w: path %q resolves via symlink outside workspace %q", ErrPathTraversal, target, wsDir)
	}
	return nil
}

func isForbiddenFlagToken(tok string) bool {
	lower := strings.ToLower(strings.TrimSpace(tok))
	switch {
	case lower == "-exec", lower == "--exec", strings.HasPrefix(lower, "-exec="), strings.HasPrefix(lower, "--exec="):
		return true
	case lower == "-toolexec", lower == "--toolexec", strings.HasPrefix(lower, "-toolexec="), strings.HasPrefix(lower, "--toolexec="):
		return true
	case lower == "-vettool", lower == "--vettool", strings.HasPrefix(lower, "-vettool="), strings.HasPrefix(lower, "--vettool="):
		return true
	default:
		return false
	}
}

func hasForbiddenLinkerFlag(val string) bool {
	lower := strings.ToLower(val)
	return strings.Contains(lower, "-extld") || strings.Contains(lower, "-plugin")
}

func validateAndNormalizeArgv(wsDir, homeDir string, argv []string) ([]string, error) {
	if len(argv) == 0 {
		return nil, fmt.Errorf("%w: argv cannot be empty", ErrInvalidCommand)
	}
	argv = splitSingleTokenArgv(argv)
	exe := argv[0]
	if !IsAllowedCommand(exe) {
		if exe == "git" || exe == "grep" || exe == "rg" {
			return nil, fmt.Errorf("%w: executable %q is not in allowlist; the broker runs build and test tools only, so run %s in a shell", ErrInvalidCommand, exe, exe)
		}
		return nil, fmt.Errorf("%w: executable %q is not in allowlist", ErrInvalidCommand, exe)
	}
	for i, arg := range argv {
		if strings.IndexByte(arg, 0) >= 0 {
			return nil, fmt.Errorf("%w: NUL byte in argv[%d]", ErrForbiddenFlag, i)
		}
		if i == 0 {
			continue
		}
		if err := validateArgTraversal(wsDir, arg); err != nil {
			return nil, err
		}
	}

	out := append([]string(nil), argv...)

	goSubIdx, goSubCmd := -1, ""
	if exe == "go" {
		goSubIdx, goSubCmd = findGoSubcommand(out)
	}

	// For `go test`, only `-args` (after the subcommand) stops cmd/go flag parsing;
	// `--` never stops `-toolexec`/`-exec`/`-vettool`.
	pastToolFlags := false
	for i := 1; i < len(out); i++ {
		arg := out[i]
		if (exe == "go" && goSubCmd == "test" && i > goSubIdx && arg == "-args") || (exe != "go" && arg == "--") {
			pastToolFlags = true
			continue
		}
		if !pastToolFlags && isForbiddenFlagToken(arg) {
			return nil, fmt.Errorf("%w: %q is forbidden", ErrForbiddenFlag, arg)
		}
		lower := strings.ToLower(arg)
		if !pastToolFlags && (arg == "-C" || lower == "--directory" || lower == "--manifest-path") {
			if i+1 >= len(out) {
				return nil, fmt.Errorf("%w: missing path value for %s", ErrPathTraversal, arg)
			}
			if err := ensureInsideWorkspace(wsDir, out[i+1]); err != nil {
				return nil, err
			}
		}
		if eq := strings.IndexByte(arg, '='); eq > 0 {
			lhs := strings.TrimSpace(strings.TrimRight(arg[:eq], ":+?!"))
			if strings.EqualFold(lhs, "GOCACHE") {
				val := arg[eq+1:]
				if _, err := validateGoCachePath(homeDir, val); err != nil {
					return nil, err
				}
			}
		}
		if !pastToolFlags {
			if err := validateCommandSpecificArg(wsDir, exe, out, i); err != nil {
				return nil, err
			}
		}
	}

	if exe == "go" {
		subIdx, subCmd := goSubIdx, goSubCmd
		switch subCmd {
		case "generate", "tool":
			return nil, fmt.Errorf("%w: 'go %s' is forbidden", ErrForbiddenFlag, subCmd)
		case "env":
			for i := subIdx + 1; i < len(out); i++ {
				if out[i] == "-w" || strings.HasPrefix(out[i], "-w=") {
					return nil, fmt.Errorf("%w: 'go env -w' is forbidden", ErrForbiddenFlag)
				}
			}
		case "test", "build":
			hasP := false
			for i := subIdx + 1; i < len(out); i++ {
				a := out[i]
				if a == "--" || a == "-args" {
					break
				}
				if a == "-p" || a == "--p" {
					if i+1 >= len(out) {
						return nil, fmt.Errorf("%w: %s requires a positive integer", ErrInvalidCommand, a)
					}
					n, err := strconv.Atoi(out[i+1])
					if err != nil || n < 1 {
						return nil, fmt.Errorf("%w: invalid %s value %q", ErrInvalidCommand, a, out[i+1])
					}
					hasP = true
					i++
					continue
				}
				if strings.HasPrefix(a, "-p=") || strings.HasPrefix(a, "--p=") {
					val := a[strings.IndexByte(a, '=')+1:]
					n, err := strconv.Atoi(val)
					if err != nil || n < 1 {
						return nil, fmt.Errorf("%w: invalid -p value %q", ErrInvalidCommand, val)
					}
					hasP = true
				}
			}
			if !hasP {
				injected := make([]string, 0, len(out)+2)
				injected = append(injected, out[:subIdx+1]...)
				injected = append(injected, "-p", strconv.Itoa(DefaultGoParallelism))
				injected = append(injected, out[subIdx+1:]...)
				out = injected
			}
		}
	}

	return out, nil
}

func validateCommandSpecificArg(wsDir, exe string, args []string, idx int) error {
	arg := args[idx]
	lower := strings.ToLower(arg)

	switch exe {
	case "go":
		switch {
		case lower == "-ldflags" || lower == "--ldflags":
			if idx+1 < len(args) && hasForbiddenLinkerFlag(args[idx+1]) {
				return fmt.Errorf("%w: external linker/plugin flags in %s are forbidden", ErrForbiddenFlag, arg)
			}
		case strings.HasPrefix(lower, "-ldflags=") || strings.HasPrefix(lower, "--ldflags="):
			if hasForbiddenLinkerFlag(arg[strings.IndexByte(arg, '=')+1:]) {
				return fmt.Errorf("%w: external linker/plugin flags in %q are forbidden", ErrForbiddenFlag, arg)
			}
		case lower == "-overlay" || lower == "--overlay" || lower == "-modfile" || lower == "--modfile":
			if idx+1 >= len(args) {
				return fmt.Errorf("%w: missing path value for %s", ErrPathTraversal, arg)
			}
			return ensureInsideWorkspace(wsDir, args[idx+1])
		case strings.HasPrefix(lower, "-overlay=") || strings.HasPrefix(lower, "--overlay=") || strings.HasPrefix(lower, "-modfile=") || strings.HasPrefix(lower, "--modfile="):
			return ensureInsideWorkspace(wsDir, arg[strings.IndexByte(arg, '=')+1:])
		}
	case "make":
		if eq := strings.IndexByte(arg, '='); eq > 0 {
			lhs := strings.TrimSpace(strings.TrimRight(arg[:eq], ":+?!"))
			lhsUpper := strings.ToUpper(lhs)
			switch lhsUpper {
			case "SHELL", "MAKESHELL", ".SHELLFLAGS", "MAKE", "PATH", "HOME", "XDG_CONFIG_HOME", "CC", "CXX", "FC", "LD", "AS", "AR", "GOFLAGS", "GOENV":
				return fmt.Errorf("%w: overriding make %s is forbidden", ErrForbiddenFlag, lhs)
			default:
				if isForbiddenEnvKey(lhsUpper) {
					return fmt.Errorf("%w: overriding make %s is forbidden", ErrForbiddenFlag, lhs)
				}
			}
		}
		if lower == "--eval" || strings.HasPrefix(lower, "--eval=") || lower == "-e" || lower == "--environment-overrides" {
			return fmt.Errorf("%w: make flag %q is forbidden", ErrForbiddenFlag, arg)
		}
		if strings.HasPrefix(arg, "-C") && arg != "-C" && !strings.HasPrefix(arg, "-C=") {
			return ensureInsideWorkspace(wsDir, arg[2:])
		}
		if strings.HasPrefix(arg, "-f") && arg != "-f" && !strings.HasPrefix(arg, "-f=") {
			return ensureInsideWorkspace(wsDir, arg[2:])
		}
		if strings.HasPrefix(arg, "-I") && arg != "-I" && !strings.HasPrefix(arg, "-I=") {
			return ensureInsideWorkspace(wsDir, arg[2:])
		}
		if arg == "-f" || lower == "--file" || lower == "--makefile" || arg == "-I" || lower == "--include-dir" {
			if idx+1 >= len(args) {
				return fmt.Errorf("%w: missing path value for %s", ErrPathTraversal, arg)
			}
			return ensureInsideWorkspace(wsDir, args[idx+1])
		}
		if strings.HasPrefix(lower, "-f=") || strings.HasPrefix(lower, "--file=") || strings.HasPrefix(lower, "--makefile=") || strings.HasPrefix(lower, "--include-dir=") {
			return ensureInsideWorkspace(wsDir, arg[strings.IndexByte(arg, '=')+1:])
		}
	case "npm":
		if lower == "--script-shell" || strings.HasPrefix(lower, "--script-shell=") ||
			lower == "--shell" || strings.HasPrefix(lower, "--shell=") ||
			lower == "--onload-script" || strings.HasPrefix(lower, "--onload-script=") ||
			lower == "--userconfig" || strings.HasPrefix(lower, "--userconfig=") ||
			lower == "--globalconfig" || strings.HasPrefix(lower, "--globalconfig=") {
			return fmt.Errorf("%w: npm flag %q is forbidden", ErrForbiddenFlag, arg)
		}
		if lower == "--prefix" && idx+1 < len(args) {
			return ensureInsideWorkspace(wsDir, args[idx+1])
		}
		if strings.HasPrefix(lower, "--prefix=") {
			return ensureInsideWorkspace(wsDir, arg[len("--prefix="):])
		}
	case "cargo":
		checkCargoCfg := func(v string) error {
			lv := strings.ToLower(strings.TrimSpace(v))
			if !strings.Contains(lv, "=") {
				return fmt.Errorf("%w: cargo --config file path %q is forbidden", ErrForbiddenFlag, v)
			}
			if strings.Contains(lv, "rustc") || strings.Contains(lv, "linker") || strings.Contains(lv, "runner") || strings.Contains(lv, "env.") || strings.Contains(lv, "script") {
				return fmt.Errorf("%w: cargo --config override %q is forbidden", ErrForbiddenFlag, v)
			}
			return nil
		}
		if lower == "--config" {
			if idx+1 >= len(args) {
				return fmt.Errorf("%w: missing value for %s", ErrForbiddenFlag, arg)
			}
			return checkCargoCfg(args[idx+1])
		}
		if strings.HasPrefix(lower, "--config=") {
			return checkCargoCfg(arg[len("--config="):])
		}
	case "pytest":
		if arg == "-c" || lower == "--rootdir" || lower == "--confcutdir" || lower == "--basetemp" {
			if idx+1 >= len(args) {
				return fmt.Errorf("%w: missing path value for %s", ErrPathTraversal, arg)
			}
			return ensureInsideWorkspace(wsDir, args[idx+1])
		}
		if strings.HasPrefix(lower, "-c=") || strings.HasPrefix(lower, "--rootdir=") || strings.HasPrefix(lower, "--confcutdir=") || strings.HasPrefix(lower, "--basetemp=") {
			return ensureInsideWorkspace(wsDir, arg[strings.IndexByte(arg, '=')+1:])
		}
	}
	return nil
}

func findGoSubcommand(argv []string) (int, string) {
	for i := 1; i < len(argv); i++ {
		a := argv[i]
		if a == "-C" {
			i++
			continue
		}
		if strings.HasPrefix(a, "-C=") || strings.HasPrefix(a, "-") {
			continue
		}
		return i, a
	}
	return -1, ""
}

func (b *Broker) validateAndBuildEnv(wsDir string, reqEnv map[string]string) (childEnv []string, envSubset map[string]string, effGoCache string, effProcs int, err error) {
	effGoCache = b.goCacheDir
	effProcs = b.gomaxprocs

	validatedCustom := make(map[string]string, len(reqEnv))
	for k, v := range reqEnv {
		if k == "" || strings.ContainsAny(k, "=\x00\r\n \t") {
			return nil, nil, "", 0, fmt.Errorf("%w: invalid environment variable key %q", ErrForbiddenEnv, k)
		}
		if strings.IndexByte(v, 0) >= 0 {
			return nil, nil, "", 0, fmt.Errorf("%w: NUL byte in environment variable %q", ErrForbiddenEnv, k)
		}
		upper := strings.ToUpper(k)
		// Permit safe offline Go defaults explicitly requested by callers while
		// keeping arbitrary values (and ambient host overrides) fail-closed.
		if upper == "GOPROXY" {
			if v != "off" {
				return nil, nil, "", 0, fmt.Errorf("%w: forbidden environment variable %q (only GOPROXY=off is allowed)", ErrForbiddenEnv, k)
			}
			validatedCustom["GOPROXY"] = "off"
			continue
		}
		if upper == "GOENV" {
			if v != "off" {
				return nil, nil, "", 0, fmt.Errorf("%w: forbidden environment variable %q (only GOENV=off is allowed)", ErrForbiddenEnv, k)
			}
			validatedCustom["GOENV"] = "off"
			continue
		}
		if upper == "GOTOOLCHAIN" {
			if v != "local" {
				return nil, nil, "", 0, fmt.Errorf("%w: forbidden environment variable %q (only GOTOOLCHAIN=local is allowed)", ErrForbiddenEnv, k)
			}
			validatedCustom["GOTOOLCHAIN"] = "local"
			continue
		}
		if isForbiddenEnvKey(upper) || upper == "PATH" || upper == "HOME" || upper == "XDG_CONFIG_HOME" {
			return nil, nil, "", 0, fmt.Errorf("%w: forbidden environment variable %q", ErrForbiddenEnv, k)
		}
		switch upper {
		case "GOCACHE":
			cleanGC, gErr := validateGoCachePath(b.homeDir, v)
			if gErr != nil {
				return nil, nil, "", 0, gErr
			}
			effGoCache = cleanGC
		case "GOMAXPROCS":
			n, pErr := strconv.Atoi(strings.TrimSpace(v))
			if pErr != nil || n < 1 {
				return nil, nil, "", 0, fmt.Errorf("%w: invalid GOMAXPROCS %q", ErrForbiddenEnv, v)
			}
			if n > b.gomaxprocs {
				n = b.gomaxprocs
			}
			effProcs = n
		case "GOFLAGS":
			if err := validateGOFLAGS(wsDir, v); err != nil {
				return nil, nil, "", 0, err
			}
			validatedCustom["GOFLAGS"] = v
		case "GOWORK":
			trimmed := strings.TrimSpace(v)
			if trimmed != "" && trimmed != "off" && trimmed != "auto" {
				if err := ensureInsideWorkspace(wsDir, trimmed); err != nil {
					return nil, nil, "", 0, err
				}
			}
			validatedCustom["GOWORK"] = v
		default:
			validatedCustom[k] = v
		}
	}

	envMap := make(map[string]string)
	for _, entry := range os.Environ() {
		eq := strings.IndexByte(entry, '=')
		if eq <= 0 {
			continue
		}
		k, v := entry[:eq], entry[eq+1:]
		upper := strings.ToUpper(k)
		if isForbiddenEnvKey(upper) {
			continue
		}
		if upper == "GOCACHE" || upper == "GOMAXPROCS" {
			continue
		}
		if upper == "GOFLAGS" {
			if validateGOFLAGS(wsDir, v) != nil {
				continue
			}
		}
		if upper == "GOWORK" {
			trimmed := strings.TrimSpace(v)
			if trimmed != "" && trimmed != "off" && trimmed != "auto" {
				if ensureInsideWorkspace(wsDir, trimmed) != nil {
					continue
				}
			}
		}
		envMap[k] = v
	}

	envMap["HOME"] = b.homeDir
	envMap["GOCACHE"] = effGoCache
	envMap["GOMAXPROCS"] = strconv.Itoa(effProcs)
	envMap["GOENV"] = "off"
	envMap["GOTOOLCHAIN"] = "local"
	for k, v := range validatedCustom {
		envMap[k] = v
	}
	if gf, changed := withTrimpath(envMap["GOFLAGS"]); changed {
		envMap["GOFLAGS"] = gf
		if _, ok := validatedCustom["GOFLAGS"]; ok {
			validatedCustom["GOFLAGS"] = gf
		}
	}

	envSubset = make(map[string]string, len(trackedSubsetEnvKeys)+len(validatedCustom))
	for _, k := range trackedSubsetEnvKeys {
		if v, ok := envMap[k]; ok {
			envSubset[k] = v
		}
	}
	for k, v := range validatedCustom {
		envSubset[k] = v
	}

	keys := make([]string, 0, len(envMap))
	for k := range envMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	childEnv = make([]string, 0, len(keys))
	for _, k := range keys {
		childEnv = append(childEnv, k+"="+envMap[k])
	}
	return childEnv, envSubset, effGoCache, effProcs, nil
}

func splitQuotedFields(raw string) ([]string, error) {
	var args []string
	var cur strings.Builder
	inToken := false
	var quote byte
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if quote != 0 {
			if c == quote {
				quote = 0
				continue
			}
			if quote == '"' && c == '\\' && i+1 < len(raw) {
				i++
				cur.WriteByte(raw[i])
				continue
			}
			cur.WriteByte(c)
			continue
		}
		switch c {
		case ' ', '\t', '\r', '\n':
			if inToken {
				args = append(args, cur.String())
				cur.Reset()
				inToken = false
			}
		case '\'', '"':
			quote = c
			inToken = true
		case '\\':
			inToken = true
			if i+1 < len(raw) {
				i++
				cur.WriteByte(raw[i])
			}
		default:
			inToken = true
			cur.WriteByte(c)
		}
	}
	if quote != 0 {
		return nil, fmt.Errorf("%w: unclosed quote in GOFLAGS", ErrForbiddenEnv)
	}
	if inToken {
		args = append(args, cur.String())
	}
	return args, nil
}

func validateGOFLAGS(wsDir, raw string) error {
	toks, err := splitQuotedFields(raw)
	if err != nil {
		return err
	}
	for i := 0; i < len(toks); i++ {
		tok := toks[i]
		if isForbiddenFlagToken(tok) {
			return fmt.Errorf("%w: GOFLAGS contains forbidden flag %q", ErrForbiddenFlag, tok)
		}
		if hasDotDotSegment(tok) {
			return fmt.Errorf("%w: GOFLAGS contains traversal %q", ErrPathTraversal, tok)
		}
		lower := strings.ToLower(tok)
		if (lower == "-ldflags" || lower == "--ldflags") && i+1 < len(toks) && hasForbiddenLinkerFlag(toks[i+1]) {
			return fmt.Errorf("%w: GOFLAGS external linker/plugin flag is forbidden", ErrForbiddenFlag)
		}
		if (strings.HasPrefix(lower, "-ldflags=") || strings.HasPrefix(lower, "--ldflags=")) && hasForbiddenLinkerFlag(tok[strings.IndexByte(tok, '=')+1:]) {
			return fmt.Errorf("%w: GOFLAGS external linker/plugin flag is forbidden", ErrForbiddenFlag)
		}
		if tok == "-C" || lower == "--directory" || lower == "-overlay" || lower == "--overlay" || lower == "-modfile" || lower == "--modfile" {
			if i+1 >= len(toks) {
				return fmt.Errorf("%w: GOFLAGS missing path value for %s", ErrPathTraversal, tok)
			}
			if err := ensureInsideWorkspace(wsDir, toks[i+1]); err != nil {
				return err
			}
		}
		if strings.HasPrefix(tok, "-C=") || strings.HasPrefix(lower, "--directory=") ||
			strings.HasPrefix(lower, "-overlay=") || strings.HasPrefix(lower, "--overlay=") ||
			strings.HasPrefix(lower, "-modfile=") || strings.HasPrefix(lower, "--modfile=") {
			if err := ensureInsideWorkspace(wsDir, tok[strings.IndexByte(tok, '=')+1:]); err != nil {
				return err
			}
		}
		if tok == "-p" || lower == "--p" {
			if i+1 >= len(toks) {
				return fmt.Errorf("%w: GOFLAGS -p requires positive integer", ErrInvalidCommand)
			}
			if n, pErr := strconv.Atoi(toks[i+1]); pErr != nil || n < 1 {
				return fmt.Errorf("%w: GOFLAGS invalid -p value %q", ErrInvalidCommand, toks[i+1])
			}
			i++
		} else if strings.HasPrefix(lower, "-p=") || strings.HasPrefix(lower, "--p=") {
			if n, pErr := strconv.Atoi(tok[strings.IndexByte(tok, '=')+1:]); pErr != nil || n < 1 {
				return fmt.Errorf("%w: GOFLAGS invalid -p value %q", ErrInvalidCommand, tok)
			}
		}
	}
	return nil
}
