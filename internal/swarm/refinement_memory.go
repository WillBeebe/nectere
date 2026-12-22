package swarm

import (
	"os"
	"regexp"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
)

// Pin one read-only population before the first review. An invalid pin
// makes the forecast unavailable, never a reason to switch rooms or to
// change the signed graph. No writer runs in the daemon.
type refinementMemory struct {
	reader     *memoria.Reader
	configured bool
}

var reviewRoom = regexp.MustCompile(`^refinements-v1-[a-z0-9][a-z0-9_-]{0,47}$`)

func openRefinementMemory() refinementMemory {
	dir, room, pin := os.Getenv("NECTERE_REFINEMENT_MEMORY_DIR"), os.Getenv("NECTERE_REFINEMENT_MEMORY_ROOM"), os.Getenv("NECTERE_REFINEMENT_MEMORY_VERSION")
	m := refinementMemory{configured: dir != "" || room != "" || pin != ""}
	if dir == "" || !reviewRoom.MatchString(room) || pin == "" {
		return m
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return m
	}
	defer root.Close()
	m.reader, _ = memoria.Open(root.FS(), room, pin)
	return m
}

// Pass and input count use the same 1, 2, 3+ buckets as the offline
// measurement bridge. Keep the estimate separate from the pass outcome.
// The model never sees this prior. The board gets no paths or evidence.
func (m refinementMemory) annotate(meta map[string]string, pass, inputs int) {
	if !m.configured {
		return
	}
	f, err := m.reader.Query(min(pass, 3)-1, min(inputs, 3)-1)
	if err != nil {
		meta["memoria_forecast"] = "unavailable"
		return
	}
	meta["memoria_version"] = f.Version
	meta["memoria_forecast"] = "abstain"
	if f.Prediction != nil {
		meta["memoria_forecast"] = map[string]string{"A": "true", "B": "false", "C": "inconclusive"}[*f.Prediction]
	}
}
