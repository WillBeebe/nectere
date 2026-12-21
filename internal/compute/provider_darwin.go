package compute

import (
	"context"
	"errors"
	"os/exec"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
)

// Keep cooperative execution limited to one trusted process. This is not
// filesystem, network or resource isolation. The restriction survives exec,
// even for a program which replaces its environment and closes inherited FDs.
func singleProcessRunner(spec leaseworker.Spec, dir string) (Runner, error) {
	r, err := NewRunner(spec, Cooperative, dir)
	if err != nil {
		return nil, err
	}
	prefix := []string{"/usr/bin/sandbox-exec", "-p", "(version 1)(allow default)(deny process-fork)"}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	probe := func(command string, args ...string) error {
		a := append([]string{prefix[1], prefix[2], command}, args...)
		cmd := exec.CommandContext(ctx, prefix[0], a...)
		cmd.Env = []string{"PATH=/bin:/usr/bin"}
		return cmd.Run()
	}
	if err := probe("/usr/bin/true"); err != nil {
		return nil, err
	}
	// A shell background job must fork, unlike its last foreground command.
	err = probe("/bin/sh", "-c", "/usr/bin/true & wait")
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() <= 0 || ctx.Err() != nil {
		return nil, errors.New("unable to verify cooperative child-process restriction")
	}
	r.(*coopRunner).commandPrefix = prefix
	return r, nil
}
