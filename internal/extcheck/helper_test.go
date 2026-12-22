package extcheck

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/exthelper"
	"github.com/WillBeebe/nectere/v2/internal/execagents"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// Run this test binary under a new basename as an out-of-process witness.
// It has no access to the fixture's in-memory manager or signing identities.
func TestMain(m *testing.M) {
	name := filepath.Base(os.Args[0])
	switch name {
	case "nectere-example", "nectere-always-approve", "nectere-bad-usage":
		if os.Getenv("CHECK_NO_INHERIT") != "" {
			os.Exit(8)
		}
		if name == "nectere-bad-usage" && len(os.Args) > 1 && os.Args[1] == "--unsupported-nectere-flag" {
			os.Exit(0)
		}
		os.Exit(exthelper.RunCLI(name, sample(name), os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
	}
	os.Exit(m.Run())
}

type sample string

func (s sample) Name() string           { return "example-witness" }
func (s sample) Capabilities() []string { return []string{"artifact_check", "nex_witness_review"} }
func (s sample) HandleTurn(ctx context.Context, c exthelper.SidecarClient, auth exthelper.ExecAuthEnvelope, req exthelper.TurnRequest) (exthelper.TurnResponse, error) {
	if c == nil || auth.ExecToken == "" {
		return exthelper.TurnResponse{}, errors.New("missing member credential")
	}
	var check execagents.GateWitnessPayload
	if err := req.DecodePayload(&check); err != nil {
		return exthelper.TurnResponse{}, err
	}
	if req.TaskName == "" {
		return exthelper.TurnResponse{Action: "approve", Summary: "Local probe"}, nil
	}
	if check.ExpectedReportHash == "" || len(check.Checks) != 1 {
		return exthelper.TurnResponse{}, errors.New("missing report pin or digest check")
	}
	body, err := c.CallMCP(ctx, "nex_artifact_read", map[string]any{"swarm_id": req.SwarmID, "task_name": req.TaskName})
	if err != nil {
		return exthelper.TurnResponse{}, err
	}
	fields, _ := body.StructuredContent.(map[string]any)
	content, _ := fields["content"].(string)
	mismatch := fmt.Sprintf("%x", sha256.Sum256([]byte(content))) != check.Checks[0].ExpectedSHA256
	_, err = c.CallMCP(ctx, "nex_witness_review", map[string]any{
		"swarm_id": req.SwarmID, "task_name": req.TaskName, "expected_report_hash": check.ExpectedReportHash,
		"assessment": "Checked digest", "dissent": mismatch && s != "nectere-always-approve",
	})
	return exthelper.TurnResponse{Summary: "Reviewed"}, err
}

func helperFixture(t *testing.T, binary string) (string, swarm.AgentDescriptor) {
	t.Helper()
	t.Setenv("CHECK_NO_INHERIT", "sensitive")
	t.Setenv("NECTERE_OPERATION_JOURNAL", "0")
	root := t.TempDir()
	me, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(me)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	digest := sha256.New()
	if _, err := io.Copy(digest, file); err != nil {
		t.Fatal(err)
	}
	desc := swarm.AgentDescriptor{
		Name: "example-witness", DefaultRole: swarm.RoleVerifier,
		CommandSpec:     &swarm.CommandSpec{Command: "bin/" + binary},
		ExtensionHelper: true, ExtensionWitness: true, ExtensionSHA256: fmt.Sprintf("%x", digest.Sum(nil)),
	}
	if err := os.Mkdir(filepath.Join(root, "bin"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(me, filepath.Join(root, desc.CommandSpec.Command)); err != nil {
		t.Fatal(err)
	}
	return root, desc
}

func TestManagedWitness(t *testing.T) {
	root, d := helperFixture(t, "nectere-example")
	if err := Helper(t.Context(), root, d, true); err != nil {
		t.Fatal(err)
	}
	d.ExtensionSHA256 = "wrong"
	if err := Helper(t.Context(), root, d, true); err == nil || !strings.Contains(err.Error(), "digest") {
		t.Fatalf("expected a digest mismatch, got %v", err)
	}
}

func TestHelper(t *testing.T) {
	root, d := helperFixture(t, "nectere-example")
	d.DefaultRole, d.ExtensionWitness = swarm.RoleOperator, false
	if err := Helper(t.Context(), root, d, false); err != nil {
		t.Fatal(err)
	}
}

func TestRejectAlwaysApprove(t *testing.T) {
	root, d := helperFixture(t, "nectere-always-approve")
	if err := Helper(t.Context(), root, d, true); err == nil || !strings.Contains(err.Error(), "verdict") {
		t.Fatalf("expected a wrong verdict, got %v", err)
	}
}

func TestRejectIncorrectExit(t *testing.T) {
	root, d := helperFixture(t, "nectere-bad-usage")
	if err := Helper(t.Context(), root, d, true); err == nil || !strings.Contains(err.Error(), "exit code") {
		t.Fatalf("expected an incorrect exit code, got %v", err)
	}
}
