package buildbroker

import (
	"fmt"
	"io/fs"
	"os"
	"strings"
	"syscall"

	"github.com/WillBeebe/nectere/v2/internal/hygiene"
)

// Environment switches for the per-run scratch root and -trimpath default.
const (
	EnvBrokerScratch  = "NECTERE_BROKER_SCRATCH"
	EnvBrokerTrimpath = "NECTERE_BROKER_TRIMPATH"
)

// newRunScratch creates a private 0700 temp root for one brokered run under
// /tmp/nx-<uid>/ (or NECTERE_SCRATCH_ROOT). cleanup removes it however the run
// ended; when removal fails because something still writes inside it, only
// processes whose cwd is inside the root are signalled, then it retries once.
func newRunScratch() (string, func(), error) {
	if strings.TrimSpace(os.Getenv(EnvBrokerScratch)) == "0" {
		return "", nil, fmt.Errorf("broker scratch disabled")
	}
	uid := os.Getuid()
	root := hygiene.DefaultScratchRoot(uid)
	if err := os.MkdirAll(root, 0o700); err != nil {
		return "", nil, err
	}
	fi, err := os.Lstat(root)
	if err != nil {
		return "", nil, err
	}
	if fi.Mode()&fs.ModeSymlink != 0 || !fi.IsDir() {
		return "", nil, fmt.Errorf("scratch root %s is not a directory", root)
	}
	if st, ok := fi.Sys().(*syscall.Stat_t); ok && int(st.Uid) != uid {
		return "", nil, fmt.Errorf("scratch root %s is owned by uid %d", root, st.Uid)
	}
	if fi.Mode().Perm() != 0o700 {
		_ = os.Chmod(root, 0o700)
	}
	dir, err := os.MkdirTemp(root, "run-")
	if err != nil {
		return "", nil, err
	}
	home, _ := os.UserHomeDir()
	env := hygiene.SafetyEnv{Home: home, UID: uid, AllowedRoots: []string{root}, ProcRoot: "/proc"}
	return dir, func() { _, _ = hygiene.RemoveTreeSafely(dir, env, true) }, nil
}

// withTrimpath adds -trimpath to GOFLAGS so worktrees share Go cache entries,
// unless it is already present or NECTERE_BROKER_TRIMPATH=0.
func withTrimpath(goflags string) (string, bool) {
	if strings.TrimSpace(os.Getenv(EnvBrokerTrimpath)) == "0" {
		return goflags, false
	}
	for _, f := range strings.Fields(goflags) {
		if f == "-trimpath" || strings.HasPrefix(f, "-trimpath=") {
			return goflags, false
		}
	}
	return strings.TrimSpace(goflags + " -trimpath"), true
}

// splitSingleTokenArgv accepts the most common malformed call: the whole
// command in one token ("go test -race ./..."). It only splits when there are
// no shell metacharacters or quotes; anything else is validated unchanged.
func splitSingleTokenArgv(argv []string) []string {
	if len(argv) != 1 || !strings.ContainsAny(argv[0], " \t") {
		return argv
	}
	if strings.ContainsAny(argv[0], "|&;<>()$`\\\"'*?[]{}~\n\r") {
		return argv
	}
	if f := strings.Fields(argv[0]); len(f) > 0 {
		return f
	}
	return argv
}
