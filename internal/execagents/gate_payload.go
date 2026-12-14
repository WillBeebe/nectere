package execagents

// The host sends this subset of the managed witness payload. Check execution
// and review submission belong to the separately packaged helper.
type GateCheckSpec struct {
	Name           string `json:"name"`
	Kind           string `json:"kind"`
	Slot           string `json:"slot,omitempty"`
	ExpectedSHA256 string `json:"expected_sha256,omitempty"`
}

type GateWitnessPayload struct {
	ExpectedReportHash string          `json:"expected_report_hash,omitempty"`
	SwarmID            string          `json:"swarm_id,omitempty"`
	TaskName           string          `json:"task_name,omitempty"`
	Checks             []GateCheckSpec `json:"checks"`
}
