// Command nectere-compute talks only to the local Nectere compute socket.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/internal/compute"
	"github.com/WillBeebe/nectere/internal/exchange"
	"github.com/WillBeebe/nexum/v3/nex"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	path := flag.String("config", os.Getenv(exchange.ConfigEnv), "private operator configuration")
	flag.Parse()
	printJSON := json.NewEncoder(os.Stdout).Encode
	switch flag.Arg(0) {
	case "keygen":
		if flag.NArg() != 3 {
			return errors.New("keygen PARTY CREDENTIAL")
		}
		p, err := exchange.Keygen(flag.Arg(1), flag.Arg(2))
		if err != nil {
			return err
		}
		return printJSON(p)
	case "daemon-id":
		if flag.NArg() != 2 {
			return errors.New("daemon-id PATH_TO_COMLINK_DAEMON_KEY")
		}
		path := flag.Arg(1)
		if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
			id, err := nex.NewIdentity()
			if err != nil {
				return err
			}
			file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
			if err != nil {
				return err
			}
			if err := errors.Join(json.NewEncoder(file).Encode(id), file.Close()); err != nil {
				return err
			}
		}
		st, err := os.Lstat(path)
		if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 {
			return errors.New("expected private daemon key")
		}
		data, err := os.ReadFile(path)
		var id nex.Identity
		if err != nil || json.Unmarshal(data, &id) != nil {
			return errors.New("cannot read daemon key")
		}
		pub, err := id.Public()
		if err != nil {
			return err
		}
		fmt.Println(pub.ID())
		return nil
	}
	c, err := exchange.Load(*path)
	if err != nil {
		return err
	}
	cmd := exchange.Command{Op: flag.Arg(0), ID: flag.Arg(1)}
	switch cmd.Op {
	case "job":
		// Run on the provider, then send the resulting public job description
		// to the requesting harness. Nothing in this file can itself launch work.
		var nonce [16]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return err
		}
		id := hex.EncodeToString(nonce[:])
		s := c.Profile.Spec
		job := compute.Job{Request: fabrica.ReserveRequest{RequestID: id, Owner: c.Pins.Party.PartyID, AllowedMachines: []string{c.Machine.ID}, CPUMilli: c.Machine.CPUMilli, MemoryMiB: c.Machine.MemoryMiB, DurationSeconds: int64(s.TimeoutSeconds), MaxBudget: c.Profile.MaxCharge}, TaskID: nex.Hash("compute/" + id), Generation: 1, Provider: c.Machine.ID, Profile: c.Profile.Name, Isolation: c.Profile.Isolation, ProfileDigest: s.Digest(s.Workspace), Outputs: c.Profile.Outputs, MaxCharge: c.Profile.MaxCharge, Deadline: time.Now().UTC().Truncate(time.Second).Add(time.Duration(s.TimeoutSeconds) * time.Second)}
		if err := compute.ValidateJob(job); err != nil {
			return err
		}
		return printJSON(job)
	case "reserve":
		d := json.NewDecoder(os.Stdin)
		d.DisallowUnknownFields()
		if err := d.Decode(&cmd.Job); err != nil {
			return err
		}
	case "start":
		cmd.Fence, err = strconv.ParseInt(flag.Arg(2), 10, 64)
		if err != nil {
			return errors.New("start REQUEST_ID FENCE")
		}
	case "status", "release", "availability", "paired":
	case "report":
		cmd.Op = "status"
	default:
		return errors.New("expected job, reserve, start, status, release, paired, availability, report, daemon-id or keygen")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	out, err := exchange.Call(ctx, c.Dir, cmd)
	if err != nil {
		return err
	}
	if flag.Arg(0) == "report" {
		d := out.Decision
		if d == nil || d.State != compute.Released || d.Reason != "" {
			return errors.New("no successful result")
		}
		if err := compute.VerifyDecision(*d, c.Pins.Grant); err != nil {
			return err
		}
		report, err := compute.VerifyEvidence(d.Request.Job, d.Result, c.Pins.Builder)
		if err != nil {
			return err
		}
		return printJSON(json.RawMessage(report))
	}
	return printJSON(out)
}
