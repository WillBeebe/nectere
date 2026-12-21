package latent

import (
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"fmt"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/faritext"
)

// ActiveRungLevel is the default latent-space rung enforced by Nectere.
const ActiveRungLevel uint64 = 2

//go:embed latent_policy.fari
var latentPolicySource []byte

//go:embed latent_roadmap.fari
var latentRoadmapSource []byte

var (
	policyDigestOnce  sync.Once
	policyDigestHex   string
	roadmapDigestOnce sync.Once
	roadmapDigestHex  string
)

// PolicySourceSHA256 returns the SHA-256 hex digest of latent_policy.fari.
func PolicySourceSHA256() string {
	policyDigestOnce.Do(func() {
		sum := sha256.Sum256(latentPolicySource)
		policyDigestHex = hex.EncodeToString(sum[:])
	})
	return policyDigestHex
}

// RoadmapSourceSHA256 returns the SHA-256 hex digest of latent_roadmap.fari.
func RoadmapSourceSHA256() string {
	roadmapDigestOnce.Do(func() {
		sum := sha256.Sum256(latentRoadmapSource)
		roadmapDigestHex = hex.EncodeToString(sum[:])
	})
	return roadmapDigestHex
}

// TransferCheckInput supplies caller-verified metadata to CheckTransfer.
type TransferCheckInput struct {
	SenderRole      string
	PeerRole        string
	PayloadKind     string
	SameModelFP     bool
	SameHost        bool
	TokenCount      uint64
	AlreadyReviewed bool
	C2CFuserPinned  bool
	RungLevel       uint64 // defaults to ActiveRungLevel (2) when 0
}

// CheckTransfer enforces both compiled Fari 2 token_bounds and transfer_allow
// policies fail-closed. Non-grant rulings (deny or defer) return ErrLatentPolicyDenied.
func CheckTransfer(in TransferCheckInput) (LatentPolicyTransferAllowResult, error) {
	rung := in.RungLevel
	if rung == 0 {
		rung = ActiveRungLevel
	}
	kind := faritext.Keyword(in.PayloadKind)
	bounds, err := LatentPolicyTokenBounds(LatentPolicyTokenBoundsInput{
		PayloadKind: kind,
		TokenCount:  in.TokenCount,
	})
	if err != nil {
		return LatentPolicyTransferAllowResult{}, fmt.Errorf("%w: token bounds: %v", ErrLatentPolicyDenied, err)
	}
	if bounds.Ruling != "grant" {
		return LatentPolicyTransferAllowResult{Ruling: bounds.Ruling, Value: bounds.Value, Reason: bounds.Reason},
			fmt.Errorf("%w: %s", ErrLatentPolicyDenied, bounds.Reason)
	}
	res, err := LatentPolicyTransferAllow(LatentPolicyTransferAllowInput{
		SenderRole:      faritext.Keyword(in.SenderRole),
		PeerRole:        faritext.Keyword(in.PeerRole),
		PayloadKind:     kind,
		SameModelFp:     in.SameModelFP,
		SameHost:        in.SameHost,
		TokenCount:      in.TokenCount,
		AlreadyReviewed: in.AlreadyReviewed,
		C2cFuserPinned:  in.C2CFuserPinned,
		RungLevel:       rung,
	})
	if err != nil {
		return LatentPolicyTransferAllowResult{}, fmt.Errorf("%w: %v", ErrLatentPolicyDenied, err)
	}
	if res.Ruling != "grant" {
		return res, fmt.Errorf("%w: [%s] %s", ErrLatentPolicyDenied, res.Ruling, res.Reason)
	}
	return res, nil
}

// AllCapabilityIDs lists every capability codified in latent_roadmap.fari.
var AllCapabilityIDs = []string{
	"r1_prefix_fork_trees",
	"r1_fari_discrete_pointers",
	"r1_bandit_task_embeddings",
	"r2_fari_vq_packets",
	"r2_causal_sod_latent_taint",
	"r2_local_kv_handoff",
	"r2_hidden_state_probe_jev",
	"r3_crystallization_gate",
	"r3_pinned_steering_vectors",
	"r3_c2c_coalition_fuser",
}

// RoadmapEntry is a single evaluated capability from latent_roadmap.fari.
type RoadmapEntry struct {
	Capability string `json:"capability"`
	Rung       string `json:"rung"`
	Ruling     string `json:"ruling"`
	Status     string `json:"status"`
	Reason     string `json:"reason"`
}

// RoadmapSnapshot evaluates every codified capability against latent_roadmap.fari.
func RoadmapSnapshot() []RoadmapEntry {
	out := make([]RoadmapEntry, 0, len(AllCapabilityIDs))
	for _, capID := range AllCapabilityIDs {
		st, _ := LatentRoadmapCapabilityStatus(LatentRoadmapCapabilityStatusInput{Capability: capID})
		rg, _ := LatentRoadmapCapabilityRung(LatentRoadmapCapabilityRungInput{Capability: capID})
		out = append(out, RoadmapEntry{
			Capability: capID,
			Rung:       rg.Value,
			Ruling:     st.Ruling,
			Status:     st.Value,
			Reason:     st.Reason,
		})
	}
	return out
}

// CrystallizationRequired queries the compiled Rung 3 crystallization-edge policy,
// failing closed (true) on any error or unrecognized stage edge.
func CrystallizationRequired(fromStage, toStage string) (bool, string) {
	res, err := LatentRoadmapCrystallizationRequired(LatentRoadmapCrystallizationRequiredInput{
		FromStage: faritext.Keyword(fromStage),
		ToStage:   faritext.Keyword(toStage),
	})
	if err != nil || res.Ruling != "grant" {
		return true, "fail closed: crystallization policy error"
	}
	return res.Value, res.Reason
}
