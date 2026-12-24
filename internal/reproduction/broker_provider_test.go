package reproduction

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/speculum"
	"github.com/WillBeebe/speculum/capsule"
)

func TestBrokerExecutionProvider_ConformsToSpeculumHandoff(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	wsDir := t.TempDir()
	now := time.Date(2026, 12, 23, 22, 0, 0, 0, time.UTC)

	out := "ok  \texample.com/pkg\t0.01s\n"
	outSum := sha256.Sum256([]byte(out))
	broker, err := buildbroker.NewBroker(buildbroker.Config{
		RunnerID:   "repro-broker-1",
		SigningKey: priv,
		HomeDir:    t.TempDir(),
		HostCapacityProvider: func(context.Context) (buildbroker.HostCapacity, error) {
			return buildbroker.HostCapacity{CPUCores: 8, LoadAvg1m: 0.1, FreeRAMBytes: 8 << 30, TotalRAMBytes: 16 << 30}, nil
		},
		TreeHashProvider: func(context.Context, string) (string, string, error) {
			return strings.Repeat("a", 40), strings.Repeat("b", 64), nil
		},
		PkgClosureProvider: func(context.Context, string, []string) (string, error) {
			return strings.Repeat("c", 64), nil
		},
		Runner: func(_ context.Context, _ buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
			return buildbroker.ExecOutput{
				ExitCode:     0,
				StdoutSHA256: hex.EncodeToString(outSum[:]),
				StdoutTail:   out,
				StdoutBytes:  int64(len(out)),
				DurationMs:   10,
			}, nil
		},
		NowFn: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	t.Cleanup(func() { _ = broker.Close() })

	provider, err := NewBrokerExecutionProvider(BrokerExecutionProviderConfig{
		ProviderID:      "local-broker-reproducer",
		OperatorID:      "op-local",
		HostID:          "host-local",
		IsolationDomain: "local-sandbox",
		WorkspaceDir:    wsDir,
		Argv:            []string{"go", "test", "-count=1", "./..."},
		Broker:          broker,
		SigningKey:      priv,
		Now:             func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewBrokerExecutionProvider: %v", err)
	}

	req, err := capsule.NewExecutionRequest(capsule.ExecutionRequestOptions{
		SourceRevision: strings.Repeat("a", 40),
		RecipeDigest:   strings.Repeat("d", 64),
		MethodPolicy: speculum.MethodPolicy{
			Schema: speculum.MethodPolicySchema,
			Method: speculum.MethodByte,
		},
		IssuedAtUTC: now,
		Lifetime:    time.Hour,
	})
	if err != nil {
		t.Fatalf("NewExecutionRequest: %v", err)
	}

	res, err := provider.Execute(context.Background(), req)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if err := capsule.ValidateExecutionResult(req, res, provider.Public(), now.Add(time.Minute)); err != nil {
		t.Fatalf("ValidateExecutionResult: %v", err)
	}
}
