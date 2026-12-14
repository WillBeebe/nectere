// Package profiletext provides a temporary compatibility helper for host plugin
// generators while the three signed pilot extension agent mirrors under
// agents/<slug>/agent.md remain pinned by extensions.lock.json.
//
// ForHostRender returns the cleaned host-rendering markdown ONLY when both the
// agent slug and the exact SHA-256 digest of the input bytes match one of the
// pinned signed mirrors; any other input is returned unchanged. Once those
// extension packages are republished with the cleaned profiles and the mirrored
// agents/<slug>/agent.md files are updated, the digests stop matching
// automatically and this package can be removed.
package profiletext

import (
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"slices"
)

//go:embed proposed/emergent-knowledge-crystallizer.md
var emergentKnowledgeCrystallizer []byte

//go:embed proposed/federated-verifier-guild.md
var federatedVerifierGuild []byte

//go:embed proposed/mobile-accord-concierge.md
var mobileAccordConcierge []byte

type pinnedOverride struct {
	signedSHA256 string
	rendered     []byte
}

// Pinned SHA-256 digests of the unchanged signed agents/<slug>/agent.md pilot
// mirrors (verified independently against extensions.lock.json by
// internal/extension TestPilotMirrors).
var pinnedOverrides = map[string]pinnedOverride{
	"emergent-knowledge-crystallizer": {
		signedSHA256: "94f9c432fe64223f7deb3d202feb8e513827e3c92686fd0f5546c82d617553c2",
		rendered:     emergentKnowledgeCrystallizer,
	},
	"federated-verifier-guild": {
		signedSHA256: "205d0c892e405bc4e929eafe1bd18088bf65c9cb84fd798feb6914d11399cdda",
		rendered:     federatedVerifierGuild,
	},
	"mobile-accord-concierge": {
		signedSHA256: "ca5e26246b20b15a3b5251a2d92f124d2fee085c694ccfa8e9e0a0a1f2e51e3e",
		rendered:     mobileAccordConcierge,
	},
}

// ForHostRender returns the cleaned host-rendering agent.md bytes when slug
// matches one of the pinned signed extension mirrors and raw has its exact
// expected SHA-256 digest. For any other slug or any modified bytes, raw is
// returned unchanged.
func ForHostRender(slug string, raw []byte) []byte {
	entry, ok := pinnedOverrides[slug]
	if !ok {
		return raw
	}
	sum := sha256.Sum256(raw)
	if hex.EncodeToString(sum[:]) != entry.signedSHA256 {
		return raw
	}
	return slices.Clone(entry.rendered)
}
