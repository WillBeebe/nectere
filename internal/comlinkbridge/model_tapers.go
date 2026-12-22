package comlinkbridge

import (
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
)

// AttachTaperDigest stamps the active taper profile ID and source SHA-256 onto
// an outbound MidTaskTaperRequest. Only identifiers and digests cross the wire;
// never transmit executable `.fari` source from a peer.
func AttachTaperDigest(req *MidTaskTaperRequest, fromModel ...string) {
	if req == nil {
		return
	}
	id := modeltaper.Match(fromModel...)
	if id == "" || id == "default" {
		return
	}
	if tp, ok := modeltaper.Active().Get(id); ok {
		req.TaperID = id
		req.TaperDigest = tp.Digest
	}
}

// VerifyInboundTaperDigest reports whether the peer's declared taper digest
// matches the local active taper catalog. Empty digests from older peers are
// accepted for backwards compatibility.
func VerifyInboundTaperDigest(req MidTaskTaperRequest) (matches bool, localDigest string) {
	if req.TaperDigest == "" {
		return true, ""
	}
	id := req.TaperID
	if id == "" {
		id = modeltaper.Match(req.FromModel)
	}
	if tp, ok := modeltaper.Active().Get(id); ok {
		return tp.Digest == req.TaperDigest, tp.Digest
	}
	return false, ""
}
