package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/aggregation"
	"github.com/WillBeebe/nectere/v2/internal/discovery"
	"github.com/WillBeebe/nectere/v2/internal/reproduction"
	"github.com/WillBeebe/nexum/v3/portus"
)

func runCooperation(cmd string, args []string, out io.Writer) error {
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	if cmd == "discover" || cmd == "aggregate" {
		input := fs.String("input", "", "operator input JSON")
		if err := fs.Parse(args); err != nil {
			return err
		}
		if *input == "" || fs.NArg() != 0 {
			return fmt.Errorf("%s requires --input FILE", cmd)
		}
		data, err := os.ReadFile(*input)
		if err != nil {
			return err
		}
		var report []byte
		if cmd == "discover" {
			report, err = discovery.Discover(data, time.Now())
		} else {
			report, err = aggregation.Aggregate(data)
		}
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(out, string(report))
		return err
	}
	if cmd != "reproduce" {
		return fmt.Errorf("unknown cooperation command %q", cmd)
	}
	policyPath := fs.String("policy", "", "policy JSON")
	evidencePath := fs.String("evidence", "", "evidence JSON")
	owner := fs.String("owner", "", "owner artifact")
	witness := fs.String("witness", "", "witness artifact")
	dir := fs.String("dir", os.Getenv("NECTERE_REPRODUCTION_DIR"), "staging directory")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *policyPath == "" || *dir == "" || fs.NArg() != 0 || (*evidencePath == "" && (*owner != "" || *witness != "")) || (*evidencePath != "" && *owner == "") {
		return errors.New("usage: reproduce --policy FILE [--evidence FILE --owner FILE [--witness FILE]] [--dir DIR]")
	}
	read := func(path string, v any) error {
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return json.Unmarshal(b, v)
	}
	var policy reproduction.Policy
	if err := read(*policyPath, &policy); err != nil {
		return err
	}
	var evidence *reproduction.Evidence
	if *evidencePath != "" {
		evidence = &reproduction.Evidence{}
		if err := read(*evidencePath, evidence); err != nil {
			return err
		}
		if evidence.Witness != nil && *witness == "" {
			return errors.New("witness reply requires --witness FILE")
		}
	}
	result, err := reproduction.Stage(context.Background(), *dir, policy, evidence, *owner, *witness, time.Now(), portus.Options{})
	status, summary := "ok", "Reproduction policy staged"
	if err != nil {
		status, summary = "error", "Reproduction verification or staging failed."
		if errors.Is(err, reproduction.ErrNotReproduced) {
			status, summary = "attention", "Reproduction did not succeed. Check the signed verdict."
		}
	} else if evidence != nil {
		summary = "Reproduction verified and staged"
	}
	report := struct {
		Schema  string                   `json:"schema"`
		Project string                   `json:"project"`
		Status  string                   `json:"status"`
		Summary string                   `json:"summary"`
		Result  reproduction.StageResult `json:"result"`
	}{"agent-report/v1", "nectere", status, summary, result}
	if encodeErr := json.NewEncoder(out).Encode(report); encodeErr != nil {
		return encodeErr
	}
	return err
}
