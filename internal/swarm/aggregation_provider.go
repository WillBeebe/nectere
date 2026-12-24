package swarm

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/exthelper"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// concordiaMethodDomain is the signed binding for the Concordia aggregation
	// method. Changing it changes every method and acceptance hash for pinned
	// aggregation tasks, so it is part of the wire contract.
	concordiaMethodDomain = "nectere/concordia/v1"

	// concordiaBinEnv configures the optional external Concordia verifier binary
	// (built from nectere-extensions/concordia/cmd/nectere-concordia).
	concordiaBinEnv = "NECTERE_CONCORDIA_BIN"

	concordiaVerifyTimeout = 30 * time.Second
)

// aggregationProvider is the narrow internal seam behind the aggregation
// required method. It only derives bytes; assignment authority, signing,
// leases, artifact storage, protocol verification and settlement stay in
// the caller. The methods are unexported so only this package can supply an
// implementation, and the provider is selected per task by taskMethod rather
// than through any package-level mutable hook.
type aggregationProvider interface {
	// methodDomain returns the domain bound into the signed method hash.
	methodDomain() string
	// verify returns the exact primary output derived from proof under the
	// approved policy digest. It must return an error unless the proof is
	// valid for that digest and meets the policy threshold.
	verify(proof []byte, policySHA256 string) ([]byte, error)
}

// externalConcordiaProvider delegates Concordia verification to the optional
// external nectere-concordia extension binary configured by NECTERE_CONCORDIA_BIN.
// It is always non-nil and keeps methodDomain()=="nectere/concordia/v1" so
// historical taskAcceptanceHash replay remains intact even when the external
// binary is not installed; verification itself fails closed unless configured.
type externalConcordiaProvider struct{}

func (externalConcordiaProvider) methodDomain() string { return concordiaMethodDomain }

func (externalConcordiaProvider) verify(proof []byte, policySHA256 string) (_ []byte, err error) {
	defer func() {
		if err != nil {
			telemetry.RecordUsage("concordia_error", 1)
			return
		}
		telemetry.RecordUsage("concordia_ok", 1)
	}()
	bin, err := checkExternalConcordiaBin(os.Getenv(concordiaBinEnv))
	if err != nil {
		return nil, err
	}
	return runExternalConcordiaVerify(bin, proof, policySHA256)
}

// defaultAggregationProvider returns the non-nil provider bound to pinned
// aggregation tasks. It is a function, not a variable, so it cannot be swapped.
func defaultAggregationProvider() aggregationProvider { return externalConcordiaProvider{} }

var (
	errNoAggregationProvider = errors.New("aggregation: no verified provider for required method")
	errConcordiaBinUnset     = errors.New("aggregation: NECTERE_CONCORDIA_BIN is not set (install optional concordia-aggregation-verifier extension)")
	errConcordiaBinInvalid   = errors.New("aggregation: NECTERE_CONCORDIA_BIN must be an absolute path to a regular executable")
	errAggregationPolicy     = errors.New("aggregation: required method needs a lowercase SHA-256 policy digest")
	errAggregationProof      = errors.New("aggregation: missing proof")
	errAggregationEmpty      = errors.New("aggregation: provider returned no output")
)

// checkExternalConcordiaBin validates that NECTERE_CONCORDIA_BIN points to an
// absolute, existing, regular executable file.
func checkExternalConcordiaBin(raw string) (string, error) {
	bin := strings.TrimSpace(raw)
	if bin == "" {
		return "", errConcordiaBinUnset
	}
	if !filepath.IsAbs(bin) {
		return "", errConcordiaBinInvalid
	}
	resolved, err := filepath.EvalSymlinks(bin)
	if err != nil {
		return "", fmt.Errorf("%w: %v", errConcordiaBinInvalid, err)
	}
	st, err := os.Stat(resolved)
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0111 == 0 {
		return "", errConcordiaBinInvalid
	}
	return resolved, nil
}

type concordiaBoundedBuffer struct {
	buf      bytes.Buffer
	limit    int
	exceeded bool
}

func (b *concordiaBoundedBuffer) Write(p []byte) (int, error) {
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

func sha256HexBytes(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func runExternalConcordiaVerify(bin string, proof []byte, policySHA256 string) ([]byte, error) {
	payload, err := json.Marshal(struct {
		Action       string `json:"action"`
		PolicySHA256 string `json:"policy_sha256"`
		InputBase64  string `json:"input_base64"`
		SubmitReview bool   `json:"submit_review"`
	}{
		Action:       "evaluate",
		PolicySHA256: policySHA256,
		InputBase64:  base64.StdEncoding.EncodeToString(proof),
		SubmitReview: false,
	})
	if err != nil {
		return nil, fmt.Errorf("aggregation: encode request: %w", err)
	}
	frame, err := json.Marshal(exthelper.IncomingMessage{
		ID:      "verify",
		Type:    "turn",
		Payload: payload,
	})
	if err != nil {
		return nil, fmt.Errorf("aggregation: encode frame: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), concordiaVerifyTimeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, bin, "--oneshot")
	cmd.Env = exthelper.SubprocessEnv(os.Environ())
	cmd.Stdin = bytes.NewReader(frame)
	stdout := &concordiaBoundedBuffer{limit: exthelper.MaxProtocolLineBytes}
	stderr := &concordiaBoundedBuffer{limit: 4096}
	cmd.Stdout = stdout
	cmd.Stderr = stderr

	runErr := cmd.Run()
	if stdout.exceeded {
		return nil, errors.New("aggregation: external Concordia verifier response exceeded size limit")
	}

	var reply struct {
		OK    bool   `json:"ok"`
		Error string `json:"error,omitempty"`
		Data  struct {
			MethodDomain string `json:"method_domain"`
			Passed       bool   `json:"passed"`
			Dissent      bool   `json:"dissent"`
			PolicySHA256 string `json:"policy_sha256"`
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
			return nil, fmt.Errorf("aggregation: external Concordia verifier failed: %w (%s)", runErr, errText)
		}
		return nil, fmt.Errorf("aggregation: external Concordia verifier failed: %w", runErr)
	}
	if decErr != nil {
		return nil, fmt.Errorf("aggregation: invalid external Concordia verifier response: %w", decErr)
	}
	if !reply.OK || !reply.Data.Passed || reply.Data.Dissent {
		if msg := strings.TrimSpace(reply.Data.Error); msg != "" {
			return nil, errors.New(msg)
		}
		if msg := strings.TrimSpace(reply.Error); msg != "" {
			return nil, errors.New(msg)
		}
		return nil, errors.New("aggregation: external Concordia verifier rejected proof")
	}
	if reply.Data.MethodDomain != concordiaMethodDomain {
		return nil, fmt.Errorf("aggregation: external verifier method_domain mismatch %q", reply.Data.MethodDomain)
	}
	if reply.Data.PolicySHA256 != policySHA256 {
		return nil, errors.New("aggregation: policy digest mismatch")
	}
	if reply.Data.ProofSHA256 != sha256HexBytes(proof) {
		return nil, errors.New("aggregation: external verifier proof digest mismatch")
	}
	if strings.TrimSpace(reply.Data.ReportBase64) == "" {
		return nil, errAggregationEmpty
	}
	reportBytes, err := base64.StdEncoding.DecodeString(strings.TrimSpace(reply.Data.ReportBase64))
	if err != nil || len(reportBytes) == 0 {
		return nil, errors.New("aggregation: external verifier returned invalid report bytes")
	}
	if !isHex64(reply.Data.ReportSHA256) || sha256HexBytes(reportBytes) != reply.Data.ReportSHA256 {
		return nil, errors.New("aggregation: external verifier report digest mismatch")
	}
	var reportHeader struct {
		Schema string `json:"schema"`
		Result struct {
			AggregationSHA256 string `json:"aggregation_sha256"`
		} `json:"result"`
	}
	dec := json.NewDecoder(bytes.NewReader(reportBytes))
	if err := dec.Decode(&reportHeader); err != nil {
		return nil, fmt.Errorf("aggregation: external verifier returned non-JSON report: %w", err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return nil, errors.New("aggregation: external verifier returned trailing JSON in report")
	}
	if reportHeader.Schema != "agent-report/v1" || reportHeader.Result.AggregationSHA256 != policySHA256 {
		return nil, errors.New("aggregation: external verifier report envelope mismatch")
	}
	return reportBytes, nil
}

// aggregationMethodHash returns the signed method hash, or "" when the
// provider is unavailable so that callers comparing it fail closed.
func aggregationMethodHash(p aggregationProvider, pin string) string {
	if p == nil || p.methodDomain() == "" {
		return ""
	}
	return nex.Hash([2]string{p.methodDomain(), pin})
}

// verifyAggregation derives the primary output for proof, failing closed on a
// nil provider, malformed policy digest, empty proof or empty result.
func verifyAggregation(p aggregationProvider, proof []byte, pin string) ([]byte, error) {
	if p == nil || p.methodDomain() == "" {
		return nil, errNoAggregationProvider
	}
	if !isHex64(pin) {
		return nil, errAggregationPolicy
	}
	if len(proof) == 0 {
		return nil, errAggregationProof
	}
	out, err := p.verify(proof, pin)
	if err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, errAggregationEmpty
	}
	return out, nil
}

// checkAggregationAcceptance re-derives the output from the reviewed proof and
// requires it to equal the stored task output byte for byte. The stored
// output is read only after the proof verifies, matching the original order.
func checkAggregationAcceptance(p aggregationProvider, proof []byte, pin string, readOutput func() ([]byte, error)) error {
	expected, err := verifyAggregation(p, proof, pin)
	if err != nil {
		return err
	}
	if readOutput == nil {
		return errors.New("aggregation: missing task output")
	}
	actual, err := readOutput()
	if err != nil {
		return err
	}
	if !bytes.Equal(actual, expected) {
		return errors.New("task output does not match verified aggregate")
	}
	return nil
}
