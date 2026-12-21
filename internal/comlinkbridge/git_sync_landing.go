package comlinkbridge

import (
	"context"
	"crypto/ed25519"
	"fmt"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/workspacecow"
)

// LandRemoteCodeSyncRequest configures Comlink git-ref (or bundle/packet-mesh)
// auto-landing through the shared workspacecow Continuous Atomic Landing Queue.
type LandRemoteCodeSyncRequest struct {
	RepoDir            string
	SwarmID            string
	TaskName           string
	WorkerName         string
	Generation         int
	Spec               CodeSyncSpec
	BundleBytes        []byte
	PacketMesh         PacketMeshFetcher
	PacketAuthorPub    ed25519.PublicKey
	BundleSHA256       string
	LocalGitRemote     string
	MaxBundleBytes     int64
	SkipFetch          bool // true when ApplyCodeSync already fetched Spec.CommitSHA locally
	Mode               workspacecow.LandingMode
	CommitMessage      string
	AuthorName         string
	AuthorEmail        string
	Verify             workspacecow.VerifyFunc
	AllowDisjointDirty *bool
	KeepIsolatedRef    bool // when false (default), deletes temporary refs/nectere/in/... after clean landing
}

// LandRemoteCodeSyncResult records both the Comlink code-sync provenance and
// the atomic 3-way landing outcome.
type LandRemoteCodeSyncResult struct {
	Landing         *workspacecow.LandingResult `json:"landing"`
	CodeSyncMode    string                      `json:"code_sync_mode"`
	RemoteRefName   string                      `json:"remote_ref_name,omitempty"`
	RemoteCommitSHA string                      `json:"remote_commit_sha,omitempty"`
	RemoteBaseSHA   string                      `json:"remote_base_sha,omitempty"`
	IsolatedRef     string                      `json:"isolated_ref,omitempty"`
}

// GitSyncAutoLander adapts accepted remote Linux fuse-overlayfs (or worktree)
// Comlink worker deliverables synced via git_ref/git_bundle/packet_mesh onto
// the shared Continuous Atomic Landing Queue.
type GitSyncAutoLander struct {
	queue *workspacecow.LandingQueue
}

// NewGitSyncAutoLander wraps queue so remote Comlink git-ref commits land
// through the same serialized 3-way atomic landing queue as local CoW workers.
func NewGitSyncAutoLander(queue *workspacecow.LandingQueue) (*GitSyncAutoLander, error) {
	if queue == nil {
		return nil, fmt.Errorf("%w: workspacecow.LandingQueue is required", ErrInvalidGitSpec)
	}
	return &GitSyncAutoLander{queue: queue}, nil
}

// Queue returns the underlying Continuous Atomic Landing Queue.
func (l *GitSyncAutoLander) Queue() *workspacecow.LandingQueue {
	if l == nil {
		return nil
	}
	return l.queue
}

// LandRemoteCodeSync verifies and fetches req.Spec into an isolated ref (never
// touching HEAD or FETCH_HEAD), resolves the remote commit and base ancestor,
// and lands the minimal diff atomically through the shared LandingQueue.
func (l *GitSyncAutoLander) LandRemoteCodeSync(ctx context.Context, req LandRemoteCodeSyncRequest) (*LandRemoteCodeSyncResult, error) {
	if l == nil || l.queue == nil {
		return nil, fmt.Errorf("%w: GitSyncAutoLander queue unavailable", ErrInvalidGitSpec)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	repoDir := strings.TrimSpace(req.RepoDir)
	if repoDir == "" {
		return nil, fmt.Errorf("%w: repo_dir is required", ErrInvalidGitSpec)
	}
	mode := strings.TrimSpace(req.Spec.Mode)
	if mode == "" || mode == CodeSyncModeNone {
		headSHA, err := resolveCommitSHA(ctx, repoDir, "HEAD")
		if err != nil {
			return nil, fmt.Errorf("comlinkbridge/landing: resolve HEAD: %w", err)
		}
		return &LandRemoteCodeSyncResult{
			Landing: &workspacecow.LandingResult{
				SwarmID:      req.SwarmID,
				TaskName:     req.TaskName,
				WorkerName:   req.WorkerName,
				Generation:   uint64(max(0, req.Generation)),
				Mode:         req.Mode,
				PriorHEAD:    headSHA,
				LandedCommit: headSHA,
				EmptyDiff:    true,
			},
			CodeSyncMode: CodeSyncModeNone,
		}, nil
	}

	if err := validateGitRefComponents(req.SwarmID, req.TaskName, req.Generation); err != nil {
		return nil, err
	}
	isolatedRef, err := buildIsolatedBundleFetchRef(req.SwarmID, req.TaskName, req.Generation)
	if err != nil {
		return nil, err
	}

	if !req.SkipFetch {
		if err := ApplyCodeSync(ctx, ApplyCodeSyncRequest{
			RepoDir:         repoDir,
			SwarmID:         req.SwarmID,
			TaskName:        req.TaskName,
			Generation:      req.Generation,
			Spec:            req.Spec,
			BundleBytes:     req.BundleBytes,
			PacketMesh:      req.PacketMesh,
			PacketAuthorPub: req.PacketAuthorPub,
			BundleSHA256:    req.BundleSHA256,
			MaxBundleBytes:  req.MaxBundleBytes,
			LocalGitRemote:  req.LocalGitRemote,
		}); err != nil {
			return nil, err
		}
	}

	commitSHA := strings.TrimSpace(req.Spec.CommitSHA)
	if commitSHA == "" {
		resolved, rErr := resolveCommitSHA(ctx, repoDir, isolatedRef)
		if rErr != nil {
			return nil, fmt.Errorf("comlinkbridge/landing: resolve fetched ref %s: %w", isolatedRef, rErr)
		}
		commitSHA = resolved
	} else {
		if err := ValidateGitSHA(commitSHA); err != nil {
			return nil, err
		}
		if _, err := resolveCommitSHA(ctx, repoDir, commitSHA); err != nil {
			return nil, fmt.Errorf("comlinkbridge/landing: verify commit %s present locally: %w", commitSHA, err)
		}
	}

	baseSHA := strings.TrimSpace(req.Spec.BaseSHA)
	if baseSHA != "" {
		if err := ValidateGitSHA(baseSHA); err != nil {
			return nil, err
		}
		if _, err := resolveCommitSHA(ctx, repoDir, baseSHA); err != nil {
			// Fall back to merge-base(HEAD, commitSHA) if advertised BaseSHA is absent locally.
			baseSHA = ""
		}
	}

	commitMsg := strings.TrimSpace(req.CommitMessage)
	if commitMsg == "" {
		commitMsg = fmt.Sprintf("nectere(comlink-cow): land %s (g%d)", req.TaskName, req.Generation)
		if strings.TrimSpace(req.WorkerName) != "" {
			commitMsg += fmt.Sprintf(" (@%s)", strings.TrimSpace(req.WorkerName))
		}
	}

	landRes, err := l.queue.Land(ctx, workspacecow.LandingRequest{
		RepoDir:            repoDir,
		SwarmID:            req.SwarmID,
		TaskName:           req.TaskName,
		WorkerName:         req.WorkerName,
		Generation:         uint64(max(0, req.Generation)),
		SourceCommitSHA:    commitSHA,
		BaseCommit:         baseSHA,
		Mode:               req.Mode,
		CommitMessage:      commitMsg,
		AuthorName:         req.AuthorName,
		AuthorEmail:        req.AuthorEmail,
		Verify:             req.Verify,
		AllowDisjointDirty: req.AllowDisjointDirty,
	})
	if err != nil {
		return nil, err
	}

	if !req.KeepIsolatedRef && !req.SkipFetch {
		if unlock, lErr := lockGitCommonDir(ctx, repoDir); lErr == nil {
			_, _ = runHardenedGit(ctx, repoDir, "update-ref", "-d", "--", isolatedRef)
			unlock()
		}
	}

	return &LandRemoteCodeSyncResult{
		Landing:         landRes,
		CodeSyncMode:    mode,
		RemoteRefName:   strings.TrimSpace(req.Spec.RefName),
		RemoteCommitSHA: commitSHA,
		RemoteBaseSHA:   baseSHA,
		IsolatedRef:     isolatedRef,
	}, nil
}
