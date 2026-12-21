//go:build itest

package vertexmaas_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/harness/vertexmaas"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func liveEnvOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func openLiveVertexDriver(t *testing.T, locationEnv, defaultLocation, zdrAttested string) harness.Driver {
	t.Helper()
	if strings.TrimSpace(os.Getenv("NECTERE_VERTEX_MAAS_LIVE_ITEST")) != "1" {
		t.Skip("skipping live GCP Vertex MaaS itest (set NECTERE_VERTEX_MAAS_LIVE_ITEST=1 to run)")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	loc := liveEnvOrDefault(locationEnv, liveEnvOrDefault("VERTEX_MAAS_LOCATION", defaultLocation))
	cfg := harness.Config{
		Host: harness.HostVertexMaaS,
		ExtraEnv: map[string]string{
			vertexmaas.EnvOpenAIZDRAttested:  zdrAttested,
			vertexmaas.EnvVertexMaaSLocation: loc,
		},
	}
	if _, _, err := vertexmaas.ResolveTokenSource(ctx, cfg, nil); err != nil {
		t.Skipf("skipping live GCP Vertex MaaS itest (GCP auth unavailable: %v)", err)
	}
	if _, _, err := vertexmaas.ResolveEndpoint(ctx, cfg, ""); err != nil {
		t.Skipf("skipping live GCP Vertex MaaS itest (GCP project/endpoint unavailable: %v)", err)
	}

	drv, err := harness.Open(ctx, cfg)
	if err != nil {
		t.Fatalf("harness.Open(vertex-maas live) err = %v", err)
	}
	t.Cleanup(func() { _ = drv.Close() })
	return drv
}

func runLiveSmokeTurn(t *testing.T, drv harness.Driver, model, prompt string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	if _, err := drv.ResolveModel(ctx, model); err != nil {
		t.Fatalf("ResolveModel(%q) err = %v", model, err)
	}
	cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		RequestedModel: model,
		Title:          "Live Vertex MaaS ITest",
	})
	if err != nil {
		t.Fatalf("StartCascade(%q) err = %v", model, err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: cid,
		Prompt:    prompt,
	}); err != nil {
		t.Fatalf("SendUserCascadeMessage(%q) err = %v", model, err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, cid, true); err != nil {
		t.Fatalf("WaitForConversationFullyIdle(%q) err = %v", model, err)
	}
	snap, err := drv.GetCascadeTrajectory(ctx, cid)
	if err != nil {
		t.Fatalf("GetCascadeTrajectory(%q) err = %v", model, err)
	}
	if snap.LastError != "" {
		t.Fatalf("live Vertex MaaS (%s) error: %s", model, snap.LastError)
	}
	if strings.TrimSpace(snap.LastReply) == "" {
		t.Fatalf("live Vertex MaaS (%s) returned empty LastReply", model)
	}
	if tup, ok := drv.(lsclient.TokenUsageProvider); ok {
		usage, uErr := tup.GetCascadeTokenUsage(ctx, cid)
		if uErr != nil || usage.ModelCalls == 0 {
			t.Fatalf("live Vertex MaaS (%s) usage = %+v err=%v", model, usage, uErr)
		}
	}
}

func TestLiveITest_VertexMaaS_Grok_ZDR(t *testing.T) {
	// ZDR-compliant xAI Grok on Vertex MaaS must run WITHOUT NECTERE_OPENAI_ZDR_ATTESTED=1.
	drv := openLiveVertexDriver(t, "VERTEX_MAAS_GROK_LOCATION", "global", "")
	model := liveEnvOrDefault("VERTEX_MAAS_GROK_MODEL", "xai/grok-4-fast-non-reasoning")
	runLiveSmokeTurn(t, drv, model, "Respond with exactly one word: PONG")
}

func TestLiveITest_VertexMaaS_GPTOSS(t *testing.T) {
	// Open-weight GPT-OSS on Vertex MaaS must run WITHOUT NECTERE_OPENAI_ZDR_ATTESTED=1.
	drv := openLiveVertexDriver(t, "VERTEX_MAAS_GPTOSS_LOCATION", "global", "")
	model := liveEnvOrDefault("VERTEX_MAAS_GPTOSS_MODEL", "openai/gpt-oss-120b-maas")
	runLiveSmokeTurn(t, drv, model, "Respond with exactly one word: PONG")
}

func TestLiveITest_VertexMaaS_GPT6_LimitedGA(t *testing.T) {
	model := liveEnvOrDefault("VERTEX_MAAS_GPT6_MODEL", "openai/gpt-6.3-astra")

	// Always verify fail-closed ZDR guard locally without attestation before touching GCP.
	if err := vertexmaas.ValidateZDRPolicy(vertexmaas.ZDRPolicy{
		Model:     model,
		LookupEnv: func(string) (string, bool) { return "", false },
	}); !errors.Is(err, vertexmaas.ErrZDRPolicyDenied) {
		t.Fatalf("expected fail-closed ZDR denial for unattested %q, got %v", model, err)
	}

	if strings.TrimSpace(os.Getenv(vertexmaas.EnvOpenAIZDRAttested)) != "1" {
		t.Skipf("skipping live GPT-6 Limited GA test (set %s=1 to attest OpenAI ZDR)", vertexmaas.EnvOpenAIZDRAttested)
	}
	if strings.TrimSpace(os.Getenv("VERTEX_MAAS_GPT6_LIVE")) != "1" && strings.TrimSpace(os.Getenv("VERTEX_MAAS_GPT6_MODEL")) == "" {
		t.Skip("skipping live GPT-6 Limited GA test (set VERTEX_MAAS_GPT6_LIVE=1 or VERTEX_MAAS_GPT6_MODEL once project has Limited GA access)")
	}

	drv := openLiveVertexDriver(t, "VERTEX_MAAS_GPT6_LOCATION", "global", "1")
	runLiveSmokeTurn(t, drv, model, "Respond with exactly one word: PONG")
}
