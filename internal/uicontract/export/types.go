package export

const (
	SchemaVersion          = "design-intent/v1"
	SceneTwoDisjointChains = "two-disjoint-chains-v1"
	ClockVirtualMS         = "virtual-ms"

	MaxPayloadBytes = 65536
	MaxSteps        = 64
	MaxAtMs         = 60000

	ApprovalProposedFixture = "proposed_fixture"
)

// Expect holds the independent expected observation for a single step.
type Expect struct {
	Owner       string `json:"owner"`
	Chain       string `json:"chain"`
	Focus       string `json:"focus"`
	Sheets      int32  `json:"sheets"`
	Dimmed      bool   `json:"dimmed"`
	CameraMoved bool   `json:"camera_moved"`
}

// Step represents a single virtual-clock action and its expected observation.
type Step struct {
	AtMs   int32  `json:"at_ms"`
	Verb   string `json:"verb"`
	Target string `json:"target"`
	Expect Expect `json:"expect"`
}

// ApprovalProof binds an independent approval record to a specific intent digest, revision, and fixture ID.
type ApprovalProof struct {
	Status   string `json:"status,omitempty"`
	Digest   string `json:"digest"`
	Revision int32  `json:"revision"`
	Fixture  string `json:"fixture"`
	Approver string `json:"approver,omitempty"`
}

// Intent represents a parsed and validated design-intent/v1 document.
type Intent struct {
	Schema        string
	ID            string
	Revision      int32
	ApprovalMode  string
	ApprovalProof *ApprovalProof
	Scene         string
	Clock         string
	Steps         []Step
}

// ParseOptions controls approval-guard strictness during parsing.
type ParseOptions struct {
	AllowProposedFixture bool
}

// EmitOptions controls deterministic Fari 5 code and spec generation.
type EmitOptions struct {
	ModuleName           string
	Seed                 int64
	AllowProposedFixture bool
}

// EmittedFari holds the deterministic Fari 5 application source, external spec, and canonical digest.
type EmittedFari struct {
	FariSource      string
	SpecSource      string
	CanonicalDigest string
}
