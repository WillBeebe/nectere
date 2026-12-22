package swarm

import (
	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/swarm/workspace"
)

const defaultWorkspaceTrieKey = workspace.DefaultTrieKey

type pathLeaseMode = workspace.LeaseMode

const (
	leaseModeWrite = workspace.LeaseModeWrite
	leaseModeRead  = workspace.LeaseModeRead
)

type leaseKey = workspace.LeaseKey
type pathConflict = workspace.Conflict
type pathLeaseRequest = workspace.LeaseRequest
type pathLeaseIndex = workspace.PathIndex
type ActivePathLease = workspace.ActivePathLease

func newPathLeaseIndex() *pathLeaseIndex { return workspace.NewPathIndex() }
func NormalizePathLeaseMode(mode string) (string, error) {
	return workspace.NormalizePathLeaseMode(mode)
}
func SanitizePathPattern(raw string) (string, bool, error) { return workspace.SanitizePathPattern(raw) }
func SanitizePathList(paths []string) ([]string, error)    { return workspace.SanitizePathList(paths) }
func pathCoveredByEnvelope(path string, envelope []string) bool {
	return workspace.PathCoveredByEnvelope(path, envelope)
}
func PathCoveredByEnvelope(path string, envelope []string) bool {
	return workspace.PathCoveredByEnvelope(path, envelope)
}
func ValidatePathEnvelope(candidate, parent []string) ([]string, error) {
	return workspace.ValidatePathEnvelope(candidate, parent)
}
func ValidateTaskPathsAgainstEnvelope(name string, owned, read []string, readOnly bool, depth int, envelope []string, mode string, enforce bool) ([]string, []string, error) {
	return workspace.ValidateTaskPathsAgainstEnvelope(name, owned, read, readOnly, depth, envelope, mode, enforce)
}
func normalizeSingleWorkspaceURI(raw string) string { return activeconv.NormalizeWorkspaceKey(raw) }
func setMapAddKey[K, V comparable](m map[K]map[V]struct{}, outer K, inner V) {
	set := m[outer]
	if set == nil {
		set = make(map[V]struct{})
		m[outer] = set
	}
	set[inner] = struct{}{}
}
func setMapDelKey[K, V comparable](m map[K]map[V]struct{}, outer K, inner V) {
	set := m[outer]
	delete(set, inner)
	if len(set) == 0 {
		delete(m, outer)
	}
}
