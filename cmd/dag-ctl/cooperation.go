package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/exthelper"
	"github.com/WillBeebe/nectere/v2/internal/discovery"
	"github.com/WillBeebe/nectere/v2/internal/reproduction"
	"github.com/WillBeebe/nexum/v3/portus"
)

const (
	concordiaBinEnv       = "NECTERE_CONCORDIA_BIN"
	concordiaMethodDomain = "nectere/concordia/v1"
	concordiaCLITimeout   = 30 * time.Second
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
			report, err = runExternalConcordiaAggregate(data)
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

type boundedCLIBuffer struct {
	buf      bytes.Buffer
	limit    int
	exceeded bool
}

func (b *boundedCLIBuffer) Write(p []byte) (int, error) {
	if b.limit <= 0 {
		return len(p), nil
	}
	rem := b.limit - b.buf.Len()
	if len(p) > rem {
		if rem > 0 {
			_, _ = b.buf.Write(p[:rem])
		}
		b.exceeded = true
		return len(p), nil
	}
	return b.buf.Write(p)
}

func runExternalConcordiaAggregate(input []byte) ([]byte, error) {
	rawBin := strings.TrimSpace(os.Getenv(concordiaBinEnv))
	if rawBin == "" {
		return nil, errors.New("aggregate requires NECTERE_CONCORDIA_BIN (install the optional concordia-aggregation-verifier extension from nectere-extensions/concordia)")
	}
	if !filepath.IsAbs(rawBin) {
		return nil, errors.New("aggregate: NECTERE_CONCORDIA_BIN must be an absolute path to a regular executable")
	}
	bin, err := filepath.EvalSymlinks(rawBin)
	if err != nil {
		return nil, fmt.Errorf("aggregate: resolve NECTERE_CONCORDIA_BIN: %w", err)
	}
	st, err := os.Stat(bin)
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0111 == 0 {
		return nil, errors.New("aggregate: NECTERE_CONCORDIA_BIN must point to a regular executable")
	}

	payload, err := json.Marshal(struct {
		Action       string `json:"action"`
		InputBase64  string `json:"input_base64"`
		SubmitReview bool   `json:"submit_review"`
	}{
		Action:       "validate_policy",
		InputBase64:  base64.StdEncoding.EncodeToString(input),
		SubmitReview: false,
	})
	if err != nil {
		return nil, fmt.Errorf("aggregate: encode request: %w", err)
	}
	frame, err := json.Marshal(exthelper.IncomingMessage{
		ID:      "aggregate",
		Type:    "turn",
		Payload: payload,
	})
	if err != nil {
		return nil, fmt.Errorf("aggregate: encode frame: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), concordiaCLITimeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, bin, "--oneshot")
	cmd.Env = exthelper.SubprocessEnv(os.Environ())
	cmd.Stdin = bytes.NewReader(frame)
	stdout := &boundedCLIBuffer{limit: exthelper.MaxProtocolLineBytes}
	stderr := &boundedCLIBuffer{limit: 4096}
	cmd.Stdout = stdout
	cmd.Stderr = stderr

	runErr := cmd.Run()
	if stdout.exceeded {
		return nil, errors.New("aggregate: external Concordia verifier response exceeded size limit")
	}

	var reply struct {
		OK    bool   `json:"ok"`
		Error string `json:"error,omitempty"`
		Data  struct {
			MethodDomain string `json:"method_domain"`
			Passed       bool   `json:"passed"`
			Dissent      bool   `json:"dissent"`
			ProofSHA256  string `json:"proof_sha256"`
			ReportSHA256 string `json:"report_sha256"`
			ReportBase64 string `json:"report_base64"`
			Error        string `json:"error,omitempty"`
		} `json:"data"`
	}
	decErr := json.Unmarshal(bytes.TrimSpace(stdout.buf.Bytes()), &reply)
	if runErr != nil {
		if decErr == nil {
			if msg := strings.TrimSpace(reply.Data.Error); msg != "" {
				return nil, errors.New(msg)
			}
			if msg := strings.TrimSpace(reply.Error); msg != "" {
				return nil, errors.New(msg)
			}
		}
		if errText := strings.TrimSpace(stderr.buf.String()); errText != "" {
			return nil, fmt.Errorf("aggregate: external Concordia verifier failed: %w (%s)", runErr, errText)
		}
		return nil, fmt.Errorf("aggregate: external Concordia verifier failed: %w", runErr)
	}
	if decErr != nil {
		return nil, fmt.Errorf("aggregate: invalid external Concordia verifier response: %w", decErr)
	}
	if !reply.OK || !reply.Data.Passed || reply.Data.Dissent {
		if msg := strings.TrimSpace(reply.Data.Error); msg != "" {
			return nil, errors.New(msg)
		}
		if msg := strings.TrimSpace(reply.Error); msg != "" {
			return nil, errors.New(msg)
		}
		return nil, errors.New("aggregate: external Concordia verifier rejected input")
	}
	if reply.Data.MethodDomain != concordiaMethodDomain {
		return nil, fmt.Errorf("aggregate: unexpected method_domain %q", reply.Data.MethodDomain)
	}
	inSum := sha256.Sum256(input)
	if reply.Data.ProofSHA256 != hex.EncodeToString(inSum[:]) {
		return nil, errors.New("aggregate: external verifier proof digest mismatch")
	}
	reportBytes, err := base64.StdEncoding.DecodeString(strings.TrimSpace(reply.Data.ReportBase64))
	if err != nil || len(reportBytes) == 0 {
		return nil, errors.New("aggregate: external verifier returned invalid report bytes")
	}
	repSum := sha256.Sum256(reportBytes)
	if hex.EncodeToString(repSum[:]) != reply.Data.ReportSHA256 {
		return nil, errors.New("aggregate: external verifier report digest mismatch")
	}
	return reportBytes, nil
}
