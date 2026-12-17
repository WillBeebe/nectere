//go:build !darwin && !linux

package agentlisten

// Refuse to exchange data on platforms without a peer credential check.
func peerIsOwner(fd int) bool { return false }
