//go:build unix && !google3

// Command nectere-fari-gateway runs one end of a dedicated Ada–Nectere call.
// Peer pins, private identities and destinations come only from local files.
package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/WillBeebe/comlink/handset"
	"github.com/WillBeebe/nectere/internal/farigateway"
	"github.com/WillBeebe/nexum/v3/circuit"
	"github.com/WillBeebe/nexum/v3/nex"
	"golang.org/x/sys/unix"
)

const usage = `Usage
  nectere-fari-gateway init-local -dir DIR [-sidecar-url URL -swarm-id ID -peer NAME]
  nectere-fari-gateway ada -config DIR/ada.json
  nectere-fari-gateway nectere -config DIR/nectere.json

Use a new short directory for the local pair. Keep both files private.
Set ADA_FARI_SOCKET to the absolute path of DIR/ada.sock in the Ada process.
Run the Nectere end with the enrolled sender's NECTERE_EXEC_TOKEN.`

type profile struct {
	Role    string                   `json:"role"`
	Comlink farigateway.Config       `json:"comlink"`
	Socket  string                   `json:"socket,omitempty"`
	Swarm   *farigateway.SwarmConfig `json:"swarm,omitempty"`
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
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
	case "ada", "nectere":
		path := fs.String("config", "", "private gateway profile")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if *path == "" || fs.NArg() != 0 {
			return errors.New(usage)
		}
		cfg, err := readProfile(*path, mode)
		if err != nil {
			return err
		}
		if mode == "ada" {
			return farigateway.ServeAda(ctx, cfg.Comlink, cfg.Socket)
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
		other.Local = &handset.LocalConfig{Dir: dir, Peers: []string{other.PeerNumber}, Only: true}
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
