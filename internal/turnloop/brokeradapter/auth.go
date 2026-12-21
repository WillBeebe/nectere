package brokeradapter

import (
	"context"
	"fmt"
	"maps"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

// Standard CallerMeta keys recognized by NewLocalRunAuthResolver for dag-runner
// and MCP nex_verify_run callers without importing internal/turnloop types into
// internal/buildbroker.
const (
	MetaAuthKind        = "auth_kind"
	MetaRootSwarmID     = "root_swarm_id"
	MetaSwarmID         = "swarm_id"
	MetaTaskID          = "task_id"
	MetaLeaseID         = "lease_id"
	MetaLeaseGeneration = "lease_generation"
	MetaProtocolID      = "protocol_id"
	MetaWorkerID        = "worker_id"
	MetaGrantDigest     = "grant_digest"
	MetaLocalRunID      = "local_run_id"
	MetaAuthorizedBy    = "authorized_by"
	MetaRunExpiresAt    = "run_expires_at"
	MetaProfileID       = "profile_id"
	MetaInvocationID    = "invocation_id"
	MetaAttempt         = "attempt"
	MetaPriorityBand    = "priority_band"
)

// LocalRunAuthConfig configures NewLocalRunAuthResolver for dag-runner wiring.
type LocalRunAuthConfig struct {
	PoolID                string
	PoolIncarnation       string
	ExpectedRunnerID      string
	OperatorPrincipal     string
	DefaultRootSwarmID    string
	DefaultProfileID      string
	Profiles              map[string]contract.ResourceProfile
	PermittedWorkspaceRoots []string
	// DefaultBoundedLocalRun optionally authorizes non-task-leased local runs
	// (such as operator CLI / standalone nex_verify_run) under an explicit
	// bounded expiry. When nil, CallerMeta must supply valid TaskLease or
	// BoundedLocalRun credentials on every call (strict fail-closed).
	DefaultBoundedLocalRun *BoundedLocalRunDefaults
	StartWindow            time.Duration
}

// BoundedLocalRunDefaults configures an explicit bounded local run identity.
type BoundedLocalRunDefaults struct {
	LocalRunID   string
	AuthorizedBy string
	RunExpiresAt time.Time
}

// NewLocalRunAuthResolver builds a fail-closed AuthResolver suitable for
// dag-runner BuildBroker wiring, enforcing workspace containment, fixed
// operator-reviewed profiles, and TaskLease or BoundedLocalRun credentials.
func NewLocalRunAuthResolver(cfg LocalRunAuthConfig) (AuthResolver, error) {
	if strings.TrimSpace(cfg.PoolID) == "" || strings.TrimSpace(cfg.PoolIncarnation) == "" || strings.TrimSpace(cfg.OperatorPrincipal) == "" {
		return nil, fmt.Errorf("%w: PoolID, PoolIncarnation, and OperatorPrincipal are required", ErrInvalidConfig)
	}
	if len(cfg.Profiles) == 0 {
		return nil, fmt.Errorf("%w: at least one fixed ResourceProfile is required", ErrInvalidConfig)
	}
	profiles := maps.Clone(cfg.Profiles)
	for id, prof := range profiles {
		if err := prof.Validate(); err != nil {
			return nil, fmt.Errorf("%w: profile %q: %v", ErrInvalidConfig, id, err)
		}
		if prof.ProfileID != id {
			return nil, fmt.Errorf("%w: profile map key %q != profile_id %q", ErrInvalidConfig, id, prof.ProfileID)
		}
	}
	if len(cfg.PermittedWorkspaceRoots) == 0 {
		return nil, fmt.Errorf("%w: at least one PermittedWorkspaceRoot is required", ErrInvalidConfig)
	}
	cleanRoots := make([]string, 0, len(cfg.PermittedWorkspaceRoots))
	for _, root := range cfg.PermittedWorkspaceRoots {
		if !filepath.IsAbs(root) {
			return nil, fmt.Errorf("%w: permitted workspace root %q must be absolute", ErrInvalidConfig, root)
		}
		resolved := filepath.Clean(root)
		if eval, err := filepath.EvalSymlinks(resolved); err == nil {
			resolved = eval
		}
		cleanRoots = append(cleanRoots, resolved)
	}
	if cfg.DefaultProfileID != "" {
		if _, ok := profiles[cfg.DefaultProfileID]; !ok {
			return nil, fmt.Errorf("%w: DefaultProfileID %q not in Profiles", ErrInvalidConfig, cfg.DefaultProfileID)
		}
	}

	return func(_ context.Context, req buildbroker.ManagedAuthorizeRequest) (AuthResolution, error) {
		runnerID := strings.TrimSpace(req.RunnerID)
		if cfg.ExpectedRunnerID != "" && runnerID != cfg.ExpectedRunnerID {
			return AuthResolution{}, fmt.Errorf("%w: runner %q does not match expected %q", contract.ErrAuthorityDenied, runnerID, cfg.ExpectedRunnerID)
		}
		if runnerID == "" {
			return AuthResolution{}, fmt.Errorf("%w: empty runner_id", contract.ErrInvalidExecutionKey)
		}

		wsClean := filepath.Clean(req.WorkspaceDir)
		if eval, err := filepath.EvalSymlinks(wsClean); err == nil {
			wsClean = eval
		}
		matchedRoot := ""
		for _, root := range cleanRoots {
			if pathWithin(root, wsClean) {
				matchedRoot = root
				break
			}
		}
		if matchedRoot == "" {
			return AuthResolution{}, fmt.Errorf("%w: workspace %q outside permitted roots", contract.ErrAuthorityDenied, req.WorkspaceDir)
		}

		meta := req.CallerMeta
		profileID := strings.TrimSpace(meta[MetaProfileID])
		if profileID == "" {
			profileID = cfg.DefaultProfileID
		}
		prof, ok := profiles[profileID]
		if !ok {
			return AuthResolution{}, fmt.Errorf("%w: unknown profile %q", contract.ErrInvalidProfile, profileID)
		}

		rootSwarmID := strings.TrimSpace(meta[MetaRootSwarmID])
		if rootSwarmID == "" {
			rootSwarmID = cfg.DefaultRootSwarmID
		}

		scopeDigest := supervisor.DigestDomainString("nectere/permitted-scope/v1", matchedRoot)
		authKind := contract.ExecutionAuthKind(strings.TrimSpace(meta[MetaAuthKind]))
		if authKind == "" {
			if strings.TrimSpace(meta[MetaLeaseID]) != "" {
				authKind = contract.AuthTaskLease
			} else if strings.TrimSpace(meta[MetaLocalRunID]) != "" || cfg.DefaultBoundedLocalRun != nil {
				authKind = contract.AuthBoundedLocalRun
			}
		}

		auth := contract.CallerAuthority{
			PoolID:            cfg.PoolID,
			PoolIncarnation:   cfg.PoolIncarnation,
			RunnerID:          runnerID,
			OperatorPrincipal: cfg.OperatorPrincipal,
			RootSwarmID:       rootSwarmID,
			AuthKind:          authKind,
		}

		switch authKind {
		case contract.AuthTaskLease:
			gen, err := strconv.ParseUint(strings.TrimSpace(meta[MetaLeaseGeneration]), 10, 64)
			if err != nil || gen == 0 {
				return AuthResolution{}, fmt.Errorf("%w: invalid task_lease generation %q", contract.ErrInvalidExecutionKey, meta[MetaLeaseGeneration])
			}
			auth.SwarmID = strings.TrimSpace(meta[MetaSwarmID])
			auth.TaskID = strings.TrimSpace(meta[MetaTaskID])
			auth.LeaseID = strings.TrimSpace(meta[MetaLeaseID])
			auth.LeaseGeneration = gen
			auth.ProtocolID = strings.TrimSpace(meta[MetaProtocolID])
			auth.WorkerID = strings.TrimSpace(meta[MetaWorkerID])
			auth.GrantDigest = strings.TrimSpace(meta[MetaGrantDigest])
		case contract.AuthBoundedLocalRun:
			localRunID := strings.TrimSpace(meta[MetaLocalRunID])
			authorizedBy := strings.TrimSpace(meta[MetaAuthorizedBy])
			var expiresAt time.Time
			if rawExp := strings.TrimSpace(meta[MetaRunExpiresAt]); rawExp != "" {
				parsed, err := time.Parse(time.RFC3339Nano, rawExp)
				if err != nil {
					return AuthResolution{}, fmt.Errorf("%w: invalid run_expires_at %q", contract.ErrInvalidExecutionKey, rawExp)
				}
				expiresAt = parsed.UTC()
			}
			if cfg.DefaultBoundedLocalRun != nil {
				if localRunID == "" {
					localRunID = cfg.DefaultBoundedLocalRun.LocalRunID
				}
				if authorizedBy == "" {
					authorizedBy = cfg.DefaultBoundedLocalRun.AuthorizedBy
				}
				if expiresAt.IsZero() {
					expiresAt = cfg.DefaultBoundedLocalRun.RunExpiresAt
				}
			}
			auth.LocalRunID = localRunID
			auth.AuthorizedBy = authorizedBy
			auth.RunExpiresAt = expiresAt
			auth.ScopeDigest = scopeDigest
		default:
			return AuthResolution{}, fmt.Errorf("%w: missing or unsupported auth_kind %q", contract.ErrInvalidExecutionKey, authKind)
		}

		if err := auth.Validate(); err != nil {
			return AuthResolution{}, err
		}

		attempt, err := ParseOptionalAttempt(meta, MetaAttempt)
		if err != nil {
			return AuthResolution{}, err
		}
		band := contract.PriorityBand(strings.TrimSpace(meta[MetaPriorityBand]))
		if band != "" && !band.Valid() {
			return AuthResolution{}, fmt.Errorf("%w: invalid priority_band %q", contract.ErrInvalidProfile, band)
		}

		return AuthResolution{
			Authority:      auth,
			Profile:        prof,
			PermittedScope: matchedRoot,
			InvocationID:   strings.TrimSpace(meta[MetaInvocationID]),
			Attempt:        attempt,
			PriorityBand:   band,
			StartWindow:    cfg.StartWindow,
		}, nil
	}, nil
}

func pathWithin(root, candidate string) bool {
	if root == candidate {
		return true
	}
	return strings.HasPrefix(candidate, root+string(filepath.Separator))
}
