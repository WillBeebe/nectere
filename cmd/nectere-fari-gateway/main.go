//go:build unix && !google3

// Command nectere-fari-gateway runs one end of a dedicated Ada–Nectere call.
// Peer pins, private identities and destinations come only from local files.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/WillBeebe/comlink/endpoint"
	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nectere/v2/internal/agentlisten"
	"github.com/WillBeebe/nectere/v2/internal/farigateway"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
	"github.com/WillBeebe/nectere/v2/internal/recordpolicy"
	"github.com/WillBeebe/nexum/v3/circuit"
	"github.com/WillBeebe/nexum/v3/nex"
	"golang.org/x/sys/unix"
)

const usage = `Usage
  nectere-fari-gateway init-local -dir DIR [-sidecar-url URL -swarm-id ID -peer NAME]
  nectere-fari-gateway ada -config DIR/ada.json
  nectere-fari-gateway nectere -config DIR/nectere.json
  nectere-fari-gateway receipt -config DIR/nectere.json
  nectere-fari-gateway agents -config DIR/nectere.json [-listen]
  nectere-fari-gateway listen [-format text|tokens] -reply text|tokens
  nectere-fari-gateway forward -policy HEXDIGEST

Use a new short directory for the local pair. Keep both files private.
Set ADA_FARI_SOCKET to the absolute path of DIR/ada.sock in the Ada process.
Run the Nectere end with the enrolled sender's NECTERE_EXEC_TOKEN.
Omit swarm flags for receipt or agents. Only agents can answer an explicit
fari_reply request. It uses Ada for one separately metered inference.
For a dedicated pair with everyone's permission, -listen allows local
agent recording while the operator has explicitly enabled it in Replay.

For a remote call, start Record & listen in Replay → Ada agents first.
Pipe one unbuffered /v1/fari/stream response into listen on this machine.
Match -format and -reply to fari_format and fari_reply. This records the
caller's messages and arrival times, without verifying signatures.

The forward helper is for the private dashboard's SSH connection to a
dedicated receiver. It requires a pinned owner policy and no terminal.`

type profile struct {
	Role    string                   `json:"role"`
	Comlink farigateway.Config       `json:"comlink"`
	Socket  string                   `json:"socket,omitempty"`
	Swarm   *farigateway.SwarmConfig `json:"swarm,omitempty"`
}

func main() {
	// A lost SSH channel can signal SIGHUP or SIGPIPE on stdout. Let the
	// forward helper close its private listener before the process exits.
	signals := []os.Signal{os.Interrupt, syscall.SIGTERM}
	if len(os.Args) > 1 && os.Args[1] == "forward" {
		signals = append(signals, syscall.SIGHUP, syscall.SIGPIPE)
	}
	ctx, stop := signal.NotifyContext(context.Background(), signals...)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil && ctx.Err() == nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	mode := args[0]
	fs := flag.NewFlagSet(mode, flag.ContinueOnError)
	fs.Usage = func() { fmt.Fprintln(fs.Output(), usage) }
	switch mode {
	case "-h", "--help", "help":
		fs.Usage()
		return nil
	case "forward":
		digest := fs.String("policy", "", "pinned Ada recording policy SHA-256")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if fs.NArg() != 0 || !receiptDigest.MatchString(*digest) {
			return errors.New(usage)
		}
		if !channelFD(os.Stdin) || !channelFD(os.Stdout) {
			return errors.New("forward requires a private SSH channel without a terminal")
		}
		return forward(ctx, *digest, os.Stdin, os.Stdout)
	case "listen":
		format := fs.String("format", "text", "Ada's outgoing fari_format")
		reply := fs.String("reply", "", "required agent fari_reply")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if fs.NArg() != 0 || (*format != "text" && *format != "tokens") || (*reply != "text" && *reply != "tokens") {
			return errors.New(usage)
		}
		return listenStream(ctx, os.Stdin, *format, *reply)
	case "init-local":
		dir := fs.String("dir", "", "new private directory")
		var swarm farigateway.SwarmConfig
		fs.StringVar(&swarm.SidecarURL, "sidecar-url", "", "Nectere loopback URL")
		fs.StringVar(&swarm.SwarmID, "swarm-id", "", "swarm of the enrolled sender")
		fs.StringVar(&swarm.Peer, "peer", "", "recipient member name")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if *dir == "" || fs.NArg() != 0 {
			return errors.New(usage)
		}
		if swarm.SidecarURL != "" || swarm.SwarmID != "" || swarm.Peer != "" {
			if swarm.SidecarURL == "" || swarm.SwarmID == "" || swarm.Peer == "" {
				return errors.New("supply -sidecar-url, -swarm-id and -peer together")
			}
		}
		return initLocal(*dir, swarm)
	case "ada", "nectere", "receipt", "agents":
		path := fs.String("config", "", "private gateway profile")
		var listen bool
		if mode == "agents" {
			fs.BoolVar(&listen, "listen", false, "allow private agent playback on the same account with an active Ada recording policy")
		}
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if *path == "" || fs.NArg() != 0 {
			return errors.New(usage)
		}
		role := mode
		if mode == "receipt" || mode == "agents" {
			role = "nectere"
		}
		cfg, err := readProfile(*path, role)
		if err != nil {
			return err
		}
		if mode == "ada" {
			return farigateway.ServeAda(ctx, cfg.Comlink, cfg.Socket)
		}
		if mode == "receipt" || mode == "agents" {
			if *cfg.Swarm != (farigateway.SwarmConfig{}) || cfg.Comlink.Local == nil || !cfg.Comlink.Local.Only {
				return errors.New("receipt and agents require a local-only pair without a swarm destination")
			}
			var receive farigateway.Receiver = receiptOnly{}
			if mode == "agents" {
				agents := farigateway.Agents{Receiver: receive}
				receive = agents
				if listen {
					receive = farigateway.WithAgentRecording(agents, openAgentRecording)
				}
			}
			return farigateway.ServeNectere(ctx, cfg.Comlink, receive)
		}
		receive, err := cfg.Swarm.Receiver()
		if err != nil {
			return err
		}
		return farigateway.ServeNectere(ctx, cfg.Comlink, receive)
	default:
		return errors.New(usage)
	}
}

// Resolve the locally provisioned policy once for a new agent call. If a
// recording is absent or revoked, the call continues with no transcript.
// The gateway never needs the recording key or a dashboard credential.
func openAgentRecording(ctx context.Context, callID string) func(farirecord.Frame) {
	policy, err := recordpolicy.Load(recordpolicy.AdaAgents)
	if err != nil {
		return nil
	}
	path, err := recordpolicy.AgentSocket(policy)
	if err != nil {
		return nil
	}
	return agentlisten.Open(ctx, path, callID)
}

// receiptOnly confirms delivery at the pinned handset. It has no credentials
// for a swarm, makes no content decision and retains nothing across calls.
type receiptOnly struct{}

func (receiptOnly) Ready(ctx context.Context) error { return ctx.Err() }

func (receiptOnly) Deliver(ctx context.Context, req farigateway.Request) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if len(req.Tokens) == 0 || len(req.Tokens) > fari.MaxStreamTokensV1 {
		return "", errors.New("invalid receipt length")
	}
	raw := make([]byte, 2*len(req.Tokens))
	for i, token := range req.Tokens {
		binary.BigEndian.PutUint16(raw[2*i:], token)
	}
	return fmt.Sprintf("Received %d Fari tokens. SHA-256 %x", len(req.Tokens), sha256.Sum256(raw)), nil
}

// Reject symlinks and non-regular files before decoding any credentials.
func readProfile(path, role string) (profile, error) {
	parent, err := unix.Open(filepath.Dir(path), unix.O_DIRECTORY|unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return profile{}, errors.New("cannot open profile directory")
	}
	defer unix.Close(parent)
	var st unix.Stat_t
	if unix.Fstat(parent, &st) != nil || st.Uid != uint32(os.Getuid()) || st.Mode&0077 != 0 {
		return profile{}, errors.New("gateway profiles require a private directory owned by the current user")
	}
	fd, err := unix.Openat(parent, filepath.Base(path), unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return profile{}, errors.New("cannot open gateway profile")
	}
	file := os.NewFile(uintptr(fd), path)
	defer file.Close()
	if unix.Fstat(fd, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFREG || st.Uid != uint32(os.Getuid()) || st.Mode&0077 != 0 || st.Size > 1<<20 {
		return profile{}, errors.New("expected an owner-only regular profile file at most 1 MiB")
	}
	var cfg profile
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	if decoder.Decode(&cfg) != nil || decoder.Decode(new(any)) != io.EOF {
		return profile{}, errors.New("invalid gateway profile JSON")
	}
	if cfg.Role != role || role == "ada" && (!filepath.IsAbs(cfg.Socket) || cfg.Swarm != nil) ||
		role == "nectere" && (cfg.Socket != "" || cfg.Swarm == nil) {
		return profile{}, errors.New("gateway profile does not match the requested role")
	}
	return cfg, nil
}

// initLocal mints a fresh local-only pair. The issuer is never persisted.
func initLocal(dir string, swarm farigateway.SwarmConfig) error {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	// Comlink derives a 32-hex-digit socket basename from each number.
	if len(filepath.Join(dir, "0123456789abcdef0123456789abcdef.sock")) >= len(unix.RawSockaddrUnix{}.Path) {
		return errors.New("local Comlink sockets need a shorter directory path")
	}
	issuer, err := circuit.NewIdentity()
	if err != nil {
		return err
	}
	prefix := circuit.RandomID()[:8]
	pair := [2]profile{
		{Role: "ada", Socket: filepath.Join(dir, "ada.sock")},
		{Role: "nectere", Swarm: &swarm},
	}
	for i := range pair {
		self, other := &pair[i].Comlink, &pair[1-i].Comlink
		self.Author, err = nex.NewIdentity()
		if err != nil {
			return err
		}
		other.PeerAuthor, err = self.Author.Public()
		if err != nil {
			return err
		}
		self.Phone.Identity, err = circuit.NewIdentity()
		if err != nil {
			return err
		}
		other.PeerPhone, err = self.Phone.Identity.Public()
		if err != nil {
			return err
		}
		other.PeerNumber = prefix + circuit.RandomID() + circuit.RandomID()[8:]
		self.Phone.Credential, err = circuit.Mint(issuer, other.PeerNumber, other.PeerPhone)
		if err != nil {
			return err
		}
		self.Phone.Roots = map[string]string{prefix: base64.StdEncoding.EncodeToString(self.Phone.Credential.Mother)}
		other.Local = &endpoint.LocalConfig{Dir: dir, Peers: []string{other.PeerNumber}, Only: true}
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		return fmt.Errorf("create new pairing directory: %w", err)
	}
	for _, cfg := range pair {
		path := filepath.Join(dir, cfg.Role+".json")
		f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		enc := json.NewEncoder(f)
		enc.SetIndent("", "  ")
		err = enc.Encode(cfg)
		if err = errors.Join(err, f.Close()); err != nil {
			return fmt.Errorf("write %s profile: %w", cfg.Role, err)
		}
	}
	return nil
}
