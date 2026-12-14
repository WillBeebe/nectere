// Command nectere-compute talks only to the local Nectere compute socket.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/compute"
	"github.com/WillBeebe/nectere/internal/exchange"
	"github.com/WillBeebe/nexum/v3/nex"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := runCLI(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr, defaultRunOptions()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func runCLI(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer, opts runOptions) error {
	if len(args) == 1 && (args[0] == "--version" || args[0] == "-version" || args[0] == "version") {
		_, err := fmt.Fprintln(stdout, "nectere-compute", activeconv.BinaryVersion)
		return err
	}
	fs := flag.NewFlagSet("nectere-compute", flag.ContinueOnError)
	fs.SetOutput(stderr)
	path := fs.String("config", os.Getenv(exchange.ConfigEnv), "private operator configuration")
	peer := fs.String("peer", "", "target peer party ID or Comlink number")
	if err := fs.Parse(args); err != nil {
		return err
	}
	printJSON := json.NewEncoder(stdout).Encode
	switch fs.Arg(0) {
	case "keygen":
		if fs.NArg() != 3 {
			return errors.New("keygen PARTY CREDENTIAL")
		}
		p, err := exchange.Keygen(fs.Arg(1), fs.Arg(2))
		if err != nil {
			return err
		}
		return printJSON(p)
	case "daemon-id":
		if fs.NArg() != 2 {
			return errors.New("daemon-id PATH_TO_COMLINK_DAEMON_KEY")
		}
		keyPath := fs.Arg(1)
		if _, err := os.Lstat(keyPath); errors.Is(err, os.ErrNotExist) {
			id, err := nex.NewIdentity()
			if err != nil {
				return err
			}
			file, err := os.OpenFile(keyPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
			if err != nil {
				return err
			}
			if err := errors.Join(json.NewEncoder(file).Encode(id), file.Close()); err != nil {
				return err
			}
		}
		st, err := os.Lstat(keyPath)
		if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 {
			return errors.New("expected private daemon key")
		}
		data, err := os.ReadFile(keyPath)
		var id nex.Identity
		if err != nil || json.Unmarshal(data, &id) != nil {
			return errors.New("cannot read daemon key")
		}
		pub, err := id.Public()
		if err != nil {
			return err
		}
		fmt.Fprintln(stdout, pub.ID())
		return nil
	}
	c, err := exchange.Load(*path)
	if err != nil {
		return err
	}
	cmd := exchange.Command{Op: fs.Arg(0), Peer: strings.TrimSpace(*peer), ID: fs.Arg(1)}
	switch cmd.Op {
	case "job":
		// Run on the provider, then send the resulting public job description
		// to the requesting harness. Nothing in this file can itself launch work.
		job, err := exchange.NewJobForPeer(c, *peer)
		if err != nil {
			return err
		}
		if err := compute.ValidateJob(job); err != nil {
			return err
		}
		return printJSON(job)
	case "offer":
		if fs.NArg() != 1 {
			return errors.New("offer")
		}
		return runOfferForPeer(ctx, c, *peer, opts, stdout)
	case "run":
		if fs.NArg() != 2 || strings.TrimSpace(fs.Arg(1)) == "" {
			return errors.New("run FILE")
		}
		return runRecoverableForPeer(ctx, c, *peer, fs.Arg(1), opts, stdout)
	case "reserve":
		d := json.NewDecoder(stdin)
		d.DisallowUnknownFields()
		if err := d.Decode(&cmd.Job); err != nil {
			return err
		}
	case "start":
		cmd.Fence, err = strconv.ParseInt(fs.Arg(2), 10, 64)
		if err != nil {
			return errors.New("start REQUEST_ID FENCE")
		}
	case "status", "release", "availability", "paired":
	case "report":
		cmd.Op = "status"
	default:
		return errors.New("expected job, offer, run, reserve, start, status, release, paired, availability, report, daemon-id or keygen")
	}
	out, err := callRPC(ctx, opts, c.Dir, cmd)
	if err != nil {
		return err
	}
	if fs.Arg(0) == "report" {
		d := out.Decision
		if d == nil || d.State != compute.Released || d.Reason != "" {
			return errors.New("no successful result")
		}
		target := strings.TrimSpace(*peer)
		if target == "" {
			target = d.Request.Job.Provider
		}
		pc, err := c.ResolvePeer(target)
		if err != nil {
			return err
		}
		if err := compute.VerifyDecision(*d, pc.Pins.Grant); err != nil {
			return err
		}
		report, err := compute.VerifyEvidence(d.Request.Job, d.Result, pc.Pins.Builder)
		if err != nil {
			return err
		}
		return printJSON(json.RawMessage(report))
	}
	return printJSON(out)
}
