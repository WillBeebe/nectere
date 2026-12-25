package posta

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"time"

	libposta "github.com/WillBeebe/posta"
)

// remoteCommand is unexported so no caller can supply a remote command string.
// The far side should also pin these with a forced command in authorized_keys.
type remoteCommand string

const (
	remoteReceive  remoteCommand = "nectere-posta-receive"  // Raw envelope on stdin.
	remoteExchange remoteCommand = "nectere-posta-exchange" // One JSON request on stdin.

	defaultSSHTimeout  = 60 * time.Second
	maxReceiveResponse = 16 << 10
)

var sshAliasPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

// remoteRunner sends one bounded request to an operator-configured alias.
type remoteRunner interface {
	// Ready reports whether a request could be sent without operator action.
	// It must not contact the remote host.
	Ready(ctx context.Context, alias string) error
	Run(ctx context.Context, alias string, cmd remoteCommand, stdin []byte, maxOut int) ([]byte, error)
}

// SSHClient runs the operator's approved OpenSSH client. It reads the client's
// configuration but never writes it, and never prompts.
type SSHClient struct {
	// Binary is the absolute path of the approved client. Required.
	Binary string
	// ConfigFile optionally replaces the default client configuration (-F).
	ConfigFile string
	// AllowNewConnection permits non-interactive authentication. When false, an
	// existing multiplexed connection is required, so an unattended send can
	// never trigger a security-key touch.
	AllowNewConnection bool
	Timeout            time.Duration
}

func (c *SSHClient) baseArgs() []string {
	var args []string
	if c.ConfigFile != "" {
		args = append(args, "-F", c.ConfigFile)
	}
	args = append(args,
		"-T", "-oBatchMode=yes", "-oControlMaster=no", "-oStrictHostKeyChecking=yes", "-oUpdateHostKeys=no",
		"-oConnectTimeout=10", "-oConnectionAttempts=1", "-oServerAliveInterval=10", "-oServerAliveCountMax=2",
		"-oNumberOfPasswordPrompts=0", "-oPasswordAuthentication=no", "-oKbdInteractiveAuthentication=no",
		"-oForwardAgent=no", "-oForwardX11=no", "-oClearAllForwardings=yes", "-oTunnel=no",
		"-oPermitLocalCommand=no", "-oRemoteCommand=none", "-oRequestTTY=no", "-oEscapeChar=none",
		"-oStdinNull=no", "-oForkAfterAuthentication=no",
	)
	if !c.AllowNewConnection {
		// If the shared connection drops after Ready, fail rather than authenticate.
		args = append(args, "-oPubkeyAuthentication=no", "-oGSSAPIAuthentication=no", "-oHostbasedAuthentication=no")
	}
	return args
}

func (c *SSHClient) command(ctx context.Context, alias string, extra []string, trailing ...string) (*exec.Cmd, error) {
	if !filepath.IsAbs(c.Binary) || (c.ConfigFile != "" && !filepath.IsAbs(c.ConfigFile)) {
		return nil, fmt.Errorf("%w: absolute SSH client and config paths are required", ErrInvalidConfig)
	}
	if !sshAliasPattern.MatchString(alias) {
		return nil, fmt.Errorf("%w: invalid SSH host alias", ErrInvalidConfig)
	}
	args := append(append(c.baseArgs(), extra...), "--", alias)
	cmd := exec.CommandContext(ctx, c.Binary, append(args, trailing...)...)
	cmd.Env = append(os.Environ(), "SSH_ASKPASS_REQUIRE=never")
	cmd.WaitDelay = 2 * time.Second
	return cmd, nil
}

// Ready checks for an approved shared connection using only the local socket.
func (c *SSHClient) Ready(ctx context.Context, alias string) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cmd, err := c.command(ctx, alias, []string{"-O", "check"})
	if err != nil {
		return err
	}
	if c.AllowNewConnection {
		return nil
	}
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%w: no approved SSH connection is open for this route", ErrOperatorAction)
	}
	return nil
}

// Run sends stdin to a fixed remote command. SSH diagnostics are dropped because
// they can contain host names and paths.
func (c *SSHClient) Run(ctx context.Context, alias string, remote remoteCommand, stdin []byte, maxOut int) ([]byte, error) {
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = defaultSSHTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd, err := c.command(ctx, alias, nil, string(remote))
	if err != nil {
		return nil, err
	}
	out := &boundedBuffer{max: maxOut}
	cmd.Stdin, cmd.Stdout = bytes.NewReader(stdin), out
	err = cmd.Run()
	if out.over {
		return nil, errors.New("posta transport: SSH response too large")
	}
	if err != nil {
		return nil, errors.New("posta transport: SSH request did not complete")
	}
	return out.buf.Bytes(), nil
}

// boundedBuffer keeps its buffer unexported. Embedding bytes.Buffer would expose
// ReadFrom, which io.Copy prefers over Write and which would skip the limit.
type boundedBuffer struct {
	buf  bytes.Buffer
	max  int
	over bool
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	if b.buf.Len()+len(p) > b.max {
		b.over = true
		return 0, io.ErrShortWrite
	}
	return b.buf.Write(p)
}

// Receive outcomes are deliberately coarse, so a peer cannot use them to probe
// local trust or quota state.
const (
	receiveStored   = "stored"          // Durably stored, with a signed receipt.
	receiveUnsigned = "stored_unsigned" // Durably stored; the recipient's key is locked.
	receiveRetry    = "retry"           // Not stored; a later attempt may succeed.
	receiveDenied   = "denied"          // Not accepted.

	receiveSchema = "nectere/posta-receive/v1"
)

type receiveResponse struct {
	Schema  string                   `json:"schema"`
	Outcome string                   `json:"outcome"`
	Receipt *libposta.DepositReceipt `json:"receipt,omitempty"`
}

// ServeReceive is the restricted receive helper. It reads one bounded envelope,
// runs normal admission and writes one response. It cannot list mail, run jobs,
// or act on paths or commands from the peer. It is safe to run while the daemon
// is stopped, or alongside it in another process.
func (s *Service) ServeReceive(ctx context.Context, stdin io.Reader, stdout io.Writer) error {
	raw, err := io.ReadAll(io.LimitReader(stdin, s.pilot.MaxEnvelopeBytes+1))
	if err != nil {
		return fmt.Errorf("posta transport: read envelope: %w", err)
	}
	resp := receiveResponse{Schema: receiveSchema}
	res, admErr := s.ReceiveSealed(ctx, raw, RouteDirectSSH)
	switch {
	case admErr == nil && res.Receipt != nil:
		resp.Outcome, resp.Receipt = receiveStored, res.Receipt
	case admErr == nil:
		resp.Outcome = receiveUnsigned
	case isTransientAdmissionBlock(res.Reason, admErr) || res.Reason == "":
		// An empty reason is a local fault, not a policy decision.
		resp.Outcome = receiveRetry
	default:
		resp.Outcome = receiveDenied
	}
	return json.NewEncoder(stdout).Encode(resp)
}

func parseReceiveResponse(raw []byte) (receiveResponse, error) {
	var resp receiveResponse
	if err := decodeStrictJSON(raw, &resp); err != nil {
		return resp, fmt.Errorf("posta transport: invalid receive response: %w", err)
	}
	if resp.Schema != receiveSchema || (resp.Outcome == receiveStored) != (resp.Receipt != nil) {
		return resp, errors.New("posta transport: invalid receive response")
	}
	return resp, nil
}
