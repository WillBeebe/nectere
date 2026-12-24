// Package compute implements the paired-host compute exchange. The local
// authority owns the ledger. Callers may select an operator-defined job,
// but cannot supply an executable or host path.
package compute

import (
	"context"
	"crypto/ed25519"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nexum/v3/pactum"
)

const (
	Cooperative = "cooperative"
	Isolated    = "linux-isolated"
	Granted     = "granted"
	Denied      = "denied"
	Running     = "running"
	Released    = "released"
)

type Job struct {
	Request       fabrica.ReserveRequest `json:"request"`
	TaskID        string                 `json:"task_id"`
	Generation    uint64                 `json:"generation"`
	Provider      string                 `json:"provider"`
	Profile       string                 `json:"profile"`
	Isolation     string                 `json:"isolation"`
	ProfileDigest string                 `json:"profile_digest"`
	Outputs       []string               `json:"outputs"`
	MaxCharge     int64                  `json:"max_charge"`
	Deadline      time.Time              `json:"deadline"`
	Paid          *Allowance             `json:"paid,omitempty"`
}

// Account is an opaque local alias. Credentials never enter the protocol.
type Allowance struct {
	Account string    `json:"account"`
	Bucket  string    `json:"bucket"`
	Reset   time.Time `json:"reset"`
	Units   int64     `json:"units"`
}

type Request struct {
	Job        Job              `json:"job"`
	Agreement  pactum.Agreement `json:"agreement"`
	ProtocolID string           `json:"protocol_id"`
}

type Decision struct {
	Request   Request   `json:"request"`
	State     string    `json:"state"`
	Fence     int64     `json:"fence"`
	Unit      string    `json:"unit"`
	Expires   time.Time `json:"expires"`
	Cost      int64     `json:"cost"`
	Reason    string    `json:"reason,omitempty"`
	Result    []byte    `json:"result,omitempty"`
	Signature []byte    `json:"signature"`
}

// ProfileQuote describes an operator-configured execution profile in a Quote.
type ProfileQuote struct {
	Name           string   `json:"name"`
	Isolation      string   `json:"isolation"`
	CPUMilli       int64    `json:"cpu_milli"`
	MemoryMiB      int64    `json:"memory_mib"`
	TimeoutSeconds int      `json:"timeout_seconds"`
	MaxCharge      int64    `json:"max_charge"`
	Outputs        []string `json:"outputs"`
}

type Quote struct {
	Provider   string         `json:"provider"`
	FreeCPU    int64          `json:"free_cpu_milli"`
	FreeMemory int64          `json:"free_memory_mib"`
	Expires    time.Time      `json:"expires"`
	Isolation  string         `json:"isolation"`
	Profiles   []ProfileQuote `json:"profiles,omitempty"`
	FreeSlots  int            `json:"free_slots,omitempty"`
	TotalSlots int            `json:"total_slots,omitempty"`
}

// Only the authority uses Store. Each mutation returns the newly signed
// snapshot. Begin commits a unique unit before any worker can be launched.
type Store interface {
	Reserve(context.Context, Request) (Decision, error)
	Status(context.Context, string) (Decision, error)
	Begin(context.Context, string, int64) (Decision, error)
	Finish(context.Context, string, int64, []byte, string) (Decision, error)
	Active(context.Context) ([]Decision, error)
	Ready(context.Context) error
	Quote(context.Context) (Quote, error)
	Close() error
}

type LedgerConfig struct {
	Path    string
	Machine fabrica.Machine
	Key     ed25519.PrivateKey
	Now     func() time.Time
}

type Runner interface {
	Run(context.Context, Decision) ([]byte, error)
	Stop(context.Context, string) error
}
