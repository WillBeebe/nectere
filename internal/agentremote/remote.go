//go:build unix

// Package agentremote receives observations from an operator-configured
// Nectere gateway. Only a policy digest and lease renewals cross to the
// remote receiver.
package agentremote

import (
	"bufio"
	"context"
	"errors"
	"io"
	"os/exec"
	"regexp"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/agentlisten"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
)

type Host struct {
	Destination string `json:"destination"`
	Alias       string `json:"host_key_alias,omitempty"`
}

const (
	greeting = "nectere/ada-forward/v1\n"
	forward  = "sudo -n -u '#65532' env XDG_CONFIG_HOME=/var/lib/ada-fari/config /usr/local/bin/nectere-fari-gateway forward -policy "
)

var (
	userName = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]{0,63}$`)
	label    = regexp.MustCompile(`^[a-zA-Z0-9]([a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?$`)
	policy   = regexp.MustCompile(`^[0-9a-f]{64}$`)
	errHost  = errors.New("invalid Ada recording host or policy")
	errLink  = errors.New("Ada recording channel interrupted")
)

func hostname(s string) bool {
	if s == "" || len(s) > 253 {
		return false
	}
	for _, part := range strings.Split(s, ".") {
		if !label.MatchString(part) {
			return false
		}
	}
	return true
}

func (h Host) Valid() bool {
	name, domain, hasUser := strings.Cut(h.Destination, "@")
	if !hasUser {
		domain = name
	} else if !userName.MatchString(name) {
		return false
	}
	return hostname(domain) && (h.Alias == "" || hostname(h.Alias))
}

func (h Host) args(digest string) []string {
	args := []string{
		"-oBatchMode=yes", "-oRequestTTY=no", "-oStrictHostKeyChecking=yes",
		"-oUpdateHostKeys=no", "-oConnectTimeout=10", "-oConnectionAttempts=1",
		"-oServerAliveInterval=10", "-oServerAliveCountMax=2",
		"-oForwardAgent=no", "-oForwardX11=no", "-oClearAllForwardings=yes", "-oTunnel=no",
		"-oControlPath=none", "-oPermitLocalCommand=no", "-oProxyCommand=none",
		"-oStdinNull=no", "-oForkAfterAuthentication=no",
	}
	if h.Alias != "" {
		args = append(args, "-oHostKeyAlias="+h.Alias)
	}
	return append(args, "--", h.Destination, forward+digest)
}

// Run owns exactly one SSH channel. The recording session controls retries.
// Stdin carries only a newline heartbeat. EOF revokes the remote socket.
func Run(ctx context.Context, h Host, digest string, ready func(bool), receive func(farirecord.Frame) bool) error {
	if ready == nil || receive == nil || !h.Valid() || !policy.MatchString(digest) {
		return errHost
	}
	return session(ctx, ready, receive, func(run context.Context) *exec.Cmd {
		return exec.CommandContext(run, "/usr/bin/ssh", h.args(digest)...)
	})
}

func session(ctx context.Context, ready func(bool), receive func(farirecord.Frame) bool, command func(context.Context) *exec.Cmd) error {
	defer ready(false)
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	cmd := command(run)
	in, err := cmd.StdinPipe()
	if err != nil {
		return errLink
	}
	defer in.Close()
	out, err := cmd.StdoutPipe()
	if err != nil {
		return errLink
	}
	defer out.Close()
	// EOF lets forward unbind its private socket. Also interrupt our blocked
	// read, even if someone else inherited SSH's stdout. WaitDelay then
	// bounds the lifetime of a stuck SSH process.
	cmd.Cancel = func() error {
		err := in.Close()
		_ = out.Close()
		return err
	}
	cmd.WaitDelay = 2 * time.Second
	if cmd.Start() != nil {
		return errLink
	}
	// The remote process cannot count on seeing EOF during a network
	// partition. Renew its 12-second lease independently of incoming audio.
	// Start immediately so the first renewal can precede the greeting.
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		defer cancel()
		tick := time.NewTicker(3 * time.Second)
		defer tick.Stop()
		for run.Err() == nil {
			if _, err := io.WriteString(in, "\n"); err != nil {
				return
			}
			select {
			case <-run.Done():
				return
			case <-tick.C:
			}
		}
	}()
	setup := time.AfterFunc(20*time.Second, cancel)
	read(run, out, func() {
		setup.Stop()
		ready(true)
	}, receive)
	setup.Stop()
	cancel()
	_ = cmd.Wait()
	<-stopped
	if ctx.Err() != nil {
		return ctx.Err()
	}
	// A clean remote EOF is also a disconnect. Suppress upstream diagnostics
	// so SSH arguments, destinations and recording contents never reach logs.
	return errLink
}

func read(ctx context.Context, out io.Reader, ready func(), receive func(farirecord.Frame) bool) {
	r := bufio.NewReaderSize(out, agentlisten.MaxFrameBytes)
	line, err := r.ReadSlice('\n')
	if err != nil || string(line) != greeting || ctx.Err() != nil {
		return
	}
	ready()
	for {
		line, err = r.ReadSlice('\n')
		if err != nil || ctx.Err() != nil {
			return
		}
		f, err := agentlisten.DecodeAgentFrame(line[:len(line)-1])
		if err != nil || !receive(f) {
			return
		}
	}
}
