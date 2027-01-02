package swarm

import (
	"crypto/sha256"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"log"
	"time"
)

// Emit a revision-scoped comparison only. No names, prompts or task contents.
func observeReviewCoverage(head string, branches []cogitamus.Branch, focus []string) {
	start := time.Now()
	key := sha256.Sum256([]byte(head))
	base, r, ok := cogitamus.ReviewShadow(branches, focus)
	if !ok {
		log.Printf("[coverage-shadow/v1] head=%x tasks=%d focus=%d skipped=true", key[:12], len(branches), len(focus))
		return
	}
	log.Printf("[coverage-shadow/v1] head=%x tasks=%d baseline=%v candidate=%v before=%d after=%d examined=%d elapsed_ns=%d", key[:12], len(branches), base, r.Picks, r.Before, r.After, r.Examined, time.Since(start).Nanoseconds())
}
