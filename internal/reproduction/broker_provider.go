package reproduction

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker/speculumattest"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/speculum"
	"github.com/WillBeebe/speculum/capsule"
)

// BrokerExecutionProviderConfig configures a BuildBroker-backed implementation
// of speculum/capsule.ExecutionProvider.
type BrokerExecutionProviderConfig struct {
	ProviderID      string
	OperatorID      string
	HostID          string
	IsolationDomain string
	WorkspaceDir    string
	Argv            []string
	Broker          *buildbroker.Broker
	SigningKey      ed25519.PrivateKey
	Now             func() time.Time
}

// BrokerExecutionProvider implements capsule.ExecutionProvider on top of
// BuildBroker so Speculum Tier-2 quorum reproduction runs through the host's
// single-flight, concurrency-gated, signed BuildBroker seam.
type BrokerExecutionProvider struct {
	cfg BrokerExecutionProviderConfig
	id  nex.Identity
	pub nex.Public
}

// NewBrokerExecutionProvider validates cfg and derives a Speculum-valid
// nex.Identity from cfg.SigningKey.
func NewBrokerExecutionProvider(cfg BrokerExecutionProviderConfig) (*BrokerExecutionProvider, error) {
	if cfg.Broker == nil {
		return nil, errors.New("reproduction: build broker is required")
	}
	if strings.TrimSpace(cfg.WorkspaceDir) == "" {
		return nil, errors.New("reproduction: workspace_dir is required")
	}
	if len(cfg.Argv) == 0 {
		return nil, errors.New("reproduction: argv is required")
	}
	if strings.TrimSpace(cfg.OperatorID) == "" {
		return nil, errors.New("reproduction: operator_id is required")
	}
	if strings.TrimSpace(cfg.HostID) == "" {
		return nil, errors.New("reproduction: host_id is required")
	}
	id, pub, err := speculumattest.DeriveNexIdentity(cfg.SigningKey)
	if err != nil {
		return nil, fmt.Errorf("reproduction: derive speculum identity: %w", err)
	}
	if strings.TrimSpace(cfg.ProviderID) == "" {
		cfg.ProviderID = "nectere-buildbroker"
	}
	if cfg.Now == nil {
		cfg.Now = func() time.Time { return time.Now().UTC() }
	}
	cfg.Argv = append([]string(nil), cfg.Argv...)
	return &BrokerExecutionProvider{cfg: cfg, id: id, pub: pub}, nil
}

// Public returns the pinned Speculum/Nexum public key for this provider.
func (p *BrokerExecutionProvider) Public() nex.Public {
	if p == nil {
		return nex.Public{}
	}
	return p.pub
}

// Name returns the provider identifier.
func (p *BrokerExecutionProvider) Name() string {
	if p == nil {
		return ""
	}
	return p.cfg.ProviderID
}

// Execute runs the configured command through BuildBroker and returns a signed
// speculum/execution-result/v1 handoff document bound to req.
func (p *BrokerExecutionProvider) Execute(ctx context.Context, req capsule.ExecutionRequest) (capsule.ExecutionResult, error) {
	if p == nil || p.cfg.Broker == nil {
		return capsule.ExecutionResult{}, errors.New("reproduction: nil broker execution provider")
	}
	if strings.TrimSpace(req.RequestID) == "" {
		return capsule.ExecutionResult{}, errors.New("reproduction: execution request_id is required")
	}
	if strings.TrimSpace(req.SourceRevision) == "" {
		return capsule.ExecutionResult{}, errors.New("reproduction: execution source_revision is required")
	}
	if err := speculum.ValidateSHA256(req.RecipeDigest); err != nil {
		return capsule.ExecutionResult{}, fmt.Errorf("reproduction: invalid recipe_digest: %w", err)
	}

	res, err := p.cfg.Broker.Run(ctx, buildbroker.RunRequest{
		WorkspaceDir:  p.cfg.WorkspaceDir,
		BaseCommitSHA: req.SourceRevision,
		Argv:          append([]string(nil), p.cfg.Argv...),
		RunClass:      buildbroker.RunClassPurePinned,
	})
	if err != nil {
		return capsule.ExecutionResult{}, fmt.Errorf("reproduction: broker run failed: %w", err)
	}
	if res.Receipt.ExitCode != 0 {
		return capsule.ExecutionResult{}, fmt.Errorf("reproduction: command exited with code %d", res.Receipt.ExitCode)
	}

	artifactName := "buildbroker-repro-artifact.json"
	artifactPayload, err := json.Marshal(struct {
		SourceRevision string   `json:"source_revision"`
		RecipeDigest   string   `json:"recipe_digest"`
		Argv           []string `json:"argv"`
		TreeSHA256     string   `json:"tree_sha256"`
		ExitCode       int      `json:"exit_code"`
		StdoutSHA256   string   `json:"stdout_sha256"`
		OutputSHA256   string   `json:"output_artifact_sha256,omitempty"`
	}{
		SourceRevision: req.SourceRevision,
		RecipeDigest:   req.RecipeDigest,
		Argv:           res.Receipt.CommandArgv,
		TreeSHA256:     res.Receipt.TreeSHA256,
		ExitCode:       res.Receipt.ExitCode,
		StdoutSHA256:   res.Receipt.StdoutSHA256,
		OutputSHA256:   res.Receipt.OutputArtifactSHA256,
	})
	if err != nil {
		return capsule.ExecutionResult{}, fmt.Errorf("reproduction: marshal artifact payload: %w", err)
	}
	sum := sha256.Sum256(artifactPayload)
	artifactSHA := hex.EncodeToString(sum[:])

	mp := req.MethodPolicy
	if mp.Method == "" {
		mp = speculum.MethodPolicy{
			Schema: speculum.MethodPolicySchema,
			Method: speculum.MethodByte,
		}
	}
	now := p.cfg.Now().UTC()
	env, err := speculum.AttestExtended(speculum.ExtendedAttestOptions{
		Identity:        p.id,
		ArtifactBytes:   artifactPayload,
		ArtifactName:    artifactName,
		SourceRevision:  req.SourceRevision,
		RecipeDigest:    req.RecipeDigest,
		RecipeNote:      strings.Join(p.cfg.Argv, " "),
		BuilderLabel:    p.cfg.ProviderID,
		MethodPolicy:    &mp,
		OperatorID:      p.cfg.OperatorID,
		HostID:          p.cfg.HostID,
		IsolationDomain: p.cfg.IsolationDomain,
		Now:             now,
	})
	if err != nil {
		return capsule.ExecutionResult{}, fmt.Errorf("reproduction: AttestExtended: %w", err)
	}

	return capsule.ExecutionResult{
		Schema:          capsule.ExecutionResultSchema,
		RequestID:       req.RequestID,
		ProviderID:      p.cfg.ProviderID,
		OperatorID:      p.cfg.OperatorID,
		HostID:          p.cfg.HostID,
		IsolationDomain: p.cfg.IsolationDomain,
		ProducedArtifacts: []capsule.ProducedArtifact{
			{
				Name:      artifactName,
				SHA256:    artifactSHA,
				Size:      int64(len(artifactPayload)),
				MediaType: "application/json",
			},
		},
		ExtendedAttestation: &env,
		CompletedAtUTC:      now.Format(time.RFC3339Nano),
	}, nil
}

// Compile-time check that *BrokerExecutionProvider implements capsule.ExecutionProvider.
var _ capsule.ExecutionProvider = (*BrokerExecutionProvider)(nil)
