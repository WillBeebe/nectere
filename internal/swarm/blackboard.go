package swarm

import (
	"github.com/WillBeebe/nectere/v2/internal/swarm/collaboration"
)

type BlackboardKind = collaboration.BlackboardKind

type BlackboardStatus = collaboration.BlackboardStatus

type BlackboardPutHook = collaboration.BlackboardPutHook

const BlackboardKindFinding = collaboration.BlackboardKindFinding

const BlackboardKindContract = collaboration.BlackboardKindContract

const BlackboardKindHazard = collaboration.BlackboardKindHazard

const BlackboardKindInterfaceReservation = collaboration.BlackboardKindInterfaceReservation

const BlackboardStatusOpen = collaboration.BlackboardStatusOpen

const BlackboardStatusConfirmed = collaboration.BlackboardStatusConfirmed

const BlackboardStatusSuperseded = collaboration.BlackboardStatusSuperseded

const BlackboardStatusResolved = collaboration.BlackboardStatusResolved

var ErrDuplicateBlackboardID = collaboration.ErrDuplicateBlackboardID

var ErrRemoteParentUnsupported = collaboration.ErrRemoteParentUnsupported

var ErrInvalidBlackboardKind = collaboration.ErrInvalidBlackboardKind

var ErrInvalidBlackboardStatus = collaboration.ErrInvalidBlackboardStatus

var ErrBlackboardChainCorrupted = collaboration.ErrBlackboardChainCorrupted

func IsValidBlackboardKind(kind string) bool { return collaboration.IsValidBlackboardKind(kind) }

func IsValidBlackboardStatus(status string) bool {
	return collaboration.IsValidBlackboardStatus(status)
}

func ValidateBlackboardKind(kind string) error { return collaboration.ValidateBlackboardKind(kind) }

func ValidateBlackboardStatus(status string) error {
	return collaboration.ValidateBlackboardStatus(status)
}

type BlackboardEntry = collaboration.BlackboardEntry

type BlackboardQuery = collaboration.BlackboardQuery

type BlackboardPersistence = collaboration.BlackboardPersistence

type JSONLBlackboardPersistence = collaboration.JSONLBlackboardPersistence

func NewJSONLBlackboardPersistence(path string) *JSONLBlackboardPersistence {
	return collaboration.NewJSONLBlackboardPersistence(path)
}

func RegisterBlackboardPutHook(swarmID string, fn BlackboardPutHook) {
	collaboration.RegisterBlackboardPutHook(swarmID, fn)
}

func UnregisterBlackboardPutHook(swarmID string) { collaboration.UnregisterBlackboardPutHook(swarmID) }

type BlackboardStore = collaboration.BlackboardStore

func NewBlackboardStore(swarmID string, persistence BlackboardPersistence) (*BlackboardStore, error) {
	return collaboration.NewBlackboardStore(swarmID, persistence)
}

func OpenJSONLBlackboardStore(swarmID, path string) (*BlackboardStore, error) {
	return collaboration.OpenJSONLBlackboardStore(swarmID, path)
}

func VerifyBlackboardChain(entries []BlackboardEntry, expectedSwarmID string) error {
	return collaboration.VerifyBlackboardChain(entries, expectedSwarmID)
}

func ComputeBlackboardEntrySHA256(e BlackboardEntry) string {
	return collaboration.ComputeBlackboardEntrySHA256(e)
}

func FilterBlackboardEntries(entries []BlackboardEntry, q BlackboardQuery) []BlackboardEntry {
	return collaboration.FilterBlackboardEntries(entries, q)
}

func MergeAncestorEntries(q BlackboardQuery, layers ...[]BlackboardEntry) []BlackboardEntry {
	return collaboration.MergeAncestorEntries(q, layers...)
}

func validateBlackboardQueryFilters(q BlackboardQuery) error {
	return collaboration.ValidateBlackboardQueryFilters(q)
}

func normalizeBlackboardFilePath(p string) string {
	return collaboration.NormalizeBlackboardFilePath(p)
}

func cloneBlackboardEntry(e BlackboardEntry) BlackboardEntry {
	return collaboration.CloneBlackboardEntry(e)
}
