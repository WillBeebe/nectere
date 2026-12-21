package swarm

import (
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

func TestFileLengthWorkerKickoff(t *testing.T) {
	t.Setenv("NECTERE_FILE_LENGTH_ADVISORIES", "")
	kickoff := func(role string) string {
		return formatRoleKickoff("member", role, "title", "swarm", "goal", "ws", "", 0, "caller", "brief")
	}
	rule := activeconv.FileLengthAdvice()
	if rule == "" || !strings.Contains(kickoff(RoleWorker), rule) {
		t.Fatal("worker without edit hooks needs the same cleanup rule")
	}
	for _, role := range []string{RoleVerifier, RolePlanner, RoleCoordinator} {
		if strings.Contains(kickoff(role), rule) {
			t.Fatalf("%s should receive no cleanup instruction", role)
		}
	}
	t.Setenv("NECTERE_FILE_LENGTH_ADVISORIES", "0")
	if strings.Contains(kickoff(RoleWorker), rule) {
		t.Fatal("disabled cleanup rule in worker prompt")
	}
}
