package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/execagents"
	"github.com/WillBeebe/nectere/v2/internal/extension"
)

type execRoleSpec struct {
	binaryName string
	shortName  string
	newEngine  func() execagents.Engine
}

var execRoleSpecs = []execRoleSpec{
	{binaryName: "nectere-actuator", shortName: "actuator", newEngine: func() execagents.Engine { return execagents.NewActuatorEngine() }},
	{binaryName: "nectere-bft-authority", shortName: "bft-authority", newEngine: func() execagents.Engine { return execagents.NewBFTAuthorityEngine() }},
	{binaryName: "nectere-budget-treasurer", shortName: "budget-treasurer", newEngine: func() execagents.Engine { return execagents.NewBudgetTreasurerEngine() }},
	{binaryName: "nectere-custody-gate", shortName: "custody-gate", newEngine: func() execagents.Engine { return execagents.NewCustodyGateEngine() }},
	{binaryName: "nectere-event-sentinel", shortName: "event-sentinel", newEngine: func() execagents.Engine { return execagents.NewEventSentinelEngine() }},
	{binaryName: "nectere-gate-witness", shortName: "gate-witness"},
	{binaryName: "nectere-liveness-detector", shortName: "liveness-detector", newEngine: func() execagents.Engine { return execagents.NewLivenessDetectorEngine() }},
	{binaryName: "nectere-mesh-broker", shortName: "mesh-broker", newEngine: func() execagents.Engine { return execagents.NewMeshBrokerEngine() }},
	{binaryName: "nectere-pacer", shortName: "pacer"},
	{binaryName: "nectere-proof-verifier", shortName: "proof-verifier", newEngine: func() execagents.Engine { return execagents.NewProofVerifierEngine() }},
	{binaryName: "nectere-threshold-custodian", shortName: "threshold-custodian", newEngine: func() execagents.Engine { return execagents.NewThresholdCustodianEngine() }},
	{binaryName: "nectere-verify-worker", shortName: "verify-worker", newEngine: func() execagents.Engine { return execagents.NewVerifyWorkerEngine() }},
}

var execRolesByName = func() map[string]execRoleSpec {
	m := make(map[string]execRoleSpec, len(execRoleSpecs)*2)
	for _, spec := range execRoleSpecs {
		m[spec.binaryName] = spec
		m[spec.shortName] = spec
	}
	return m
}()

var execRolesByBinary = func() map[string]execRoleSpec {
	m := make(map[string]execRoleSpec, len(execRoleSpecs))
	for _, spec := range execRoleSpecs {
		m[spec.binaryName] = spec
	}
	return m
}()

func main() {
	os.Exit(run(os.Args, os.Stdin, os.Stdout, os.Stderr))
}

func run(argv []string, stdin io.Reader, stdout, stderr io.Writer) int {
	var argv0 string
	var args []string
	if len(argv) > 0 {
		argv0 = argv[0]
		args = argv[1:]
	}

	// Fast-path: busybox/multicall symlink dispatch via filepath.Base(os.Args[0]).
	// Matches all 12 Style #3 exec role binaries with exact CLI/exit parity.
	if spec, ok := matchArgv0Role(argv0); ok {
		return spec.run(args, stdin, stdout, stderr)
	}

	// Direct invocation (e.g., nectere-exec --role <name> ... or nectere-exec <role> ...).
	roleArg, rest, showList, showHelp, showVersion, err := parseMulticallArgs(args)
	if err != nil {
		fmt.Fprintf(stderr, "nectere-exec: %v\n", err)
		writeUsage(stderr)
		return 2
	}
	if showList {
		for _, name := range canonicalRoleNames() {
			fmt.Fprintln(stdout, name)
		}
		return 0
	}
	if roleArg == "" {
		if showVersion {
			fmt.Fprintf(stdout, "nectere-exec %s (roles: %s)\n", activeconv.BinaryVersion, strings.Join(canonicalRoleNames(), ", "))
			return 0
		}
		if showHelp {
			writeUsage(stderr)
			return 0
		}
		fmt.Fprintln(stderr, "nectere-exec: missing role (invoke via symlink or pass --role <role> / <role>)")
		writeUsage(stderr)
		return 2
	}

	spec, ok := lookupExecRole(roleArg)
	if !ok {
		fmt.Fprintf(stderr, "nectere-exec: unknown role %q (valid roles: %s)\n", roleArg, strings.Join(canonicalRoleNames(), ", "))
		return 2
	}
	return spec.run(rest, stdin, stdout, stderr)
}

func (spec execRoleSpec) run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if spec.newEngine != nil {
		return execagents.RunCLI(spec.binaryName, spec.newEngine(), args, stdin, stdout, stderr)
	}
	// Resolve aliases relative to the installed multicall binary. argv[0] may
	// be a symlink elsewhere and the working directory is caller-controlled.
	path, err := os.Executable()
	if err == nil {
		path, err = filepath.EvalSymlinks(path)
	}
	root, command := filepath.Dir(filepath.Dir(path)), "bin/"+spec.binaryName
	if err == nil {
		err = extension.VerifyBinary(root, command)
	}
	if err == nil {
		cmd := exec.Command(filepath.Join(root, command), args...)
		cmd.Stdin, cmd.Stdout, cmd.Stderr = stdin, stdout, stderr
		err = cmd.Run()
		if err == nil {
			return 0
		}
		var exit *exec.ExitError
		if errors.As(err, &exit) && exit.ExitCode() > 0 {
			return exit.ExitCode()
		}
	}
	fmt.Fprintf(stderr, "nectere-exec: %s: %v\n", spec.binaryName, err)
	return 1
}

func matchArgv0Role(argv0 string) (execRoleSpec, bool) {
	base := normalizeBinaryBase(argv0)
	if base == "" {
		return execRoleSpec{}, false
	}
	spec, ok := execRolesByBinary[base]
	return spec, ok
}

func normalizeBinaryBase(argv0 string) string {
	trimmed := strings.TrimSpace(argv0)
	if trimmed == "" {
		return ""
	}
	base := filepath.Base(trimmed)
	if strings.HasSuffix(strings.ToLower(base), ".exe") {
		base = base[:len(base)-4]
	}
	return strings.ToLower(base)
}

func lookupExecRole(raw string) (execRoleSpec, bool) {
	key := normalizeBinaryBase(raw)
	if key == "" {
		return execRoleSpec{}, false
	}
	spec, ok := execRolesByName[key]
	return spec, ok
}

func canonicalRoleNames() []string {
	out := make([]string, len(execRoleSpecs))
	for i, spec := range execRoleSpecs {
		out[i] = spec.binaryName
	}
	slices.Sort(out)
	return out
}

// parseMulticallArgs extracts --role/-role, --list-roles, or a leading positional role
// while preserving all role-specific flags (e.g. --version, --oneshot, --input) verbatim.
func parseMulticallArgs(args []string) (role string, rest []string, showList, showHelp, showVersion bool, err error) {
	rest = make([]string, 0, len(args))
	roleSet := false
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			rest = append(rest, args[i:]...)
			break
		}
		switch {
		case a == "--list-roles" || a == "-list-roles":
			showList = true
		case a == "--role" || a == "-role":
			if i+1 >= len(args) {
				return "", nil, false, false, false, fmt.Errorf("flag %s requires a role name", a)
			}
			i++
			role = args[i]
			roleSet = true
		case strings.HasPrefix(a, "--role="):
			role = strings.TrimPrefix(a, "--role=")
			if strings.TrimSpace(role) == "" {
				return "", nil, false, false, false, fmt.Errorf("flag --role requires a non-empty role name")
			}
			roleSet = true
		case strings.HasPrefix(a, "-role="):
			role = strings.TrimPrefix(a, "-role=")
			if strings.TrimSpace(role) == "" {
				return "", nil, false, false, false, fmt.Errorf("flag -role requires a non-empty role name")
			}
			roleSet = true
		case !roleSet && len(rest) == 0 && !strings.HasPrefix(a, "-"):
			role = a
			roleSet = true
		default:
			if a == "-h" || a == "--help" || a == "-help" {
				showHelp = true
			}
			if a == "--version" || a == "-version" {
				showVersion = true
			}
			rest = append(rest, a)
		}
	}
	return role, rest, showList, showHelp, showVersion, nil
}

func writeUsage(w io.Writer) {
	fmt.Fprintf(w, "Usage: nectere-exec [--role <role> | <role>] [--version] [--oneshot [--input <file>]]\n")
	fmt.Fprintf(w, "       nectere-exec --list-roles\n")
	fmt.Fprintf(w, "Or invoke via symlink as one of: %s\n", strings.Join(canonicalRoleNames(), ", "))
}
