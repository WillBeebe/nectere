package swarm

import (
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	"testing"
)

func TestHostWakeAdoptsReceiptAndPreservesLogicalMessage(t *testing.T) {
	enableClaimJournal(t, StoreBackendSQLite)
	f := newClaimJournalFixture(t)
	conv := f.state().Members["worker"].ConversationID
	obs := swarmruntime.WakeObservation{Kind: swarmruntime.WakeDelivered, SwarmID: f.id, MemberName: "worker", ConversationID: conv, Seq: 32, Reason: "review available"}
	msg := lsclient.SendMessageParams{CascadeID: conv, ClientMessageID: "logical-32", Prompt: "original prompt"}
	f.h.ls.locked(func() { f.h.ls.failNextSend[conv] = 1 })
	if err := f.mgr.journalHostWake(f.h.ctx, obs, msg); err == nil {
		t.Fatal("uncertain RPC acknowledged")
	}
	recs, err := f.mgr.operationJournal.List(f.id)
	noErr(t, err)
	if len(recs) != 1 || recs[0].Phase != state.OperationUnknown {
		t.Fatal("missing uncertain delivery")
	}
	msg.Prompt = "regenerated prompt"
	noErr(t, f.mgr.journalHostWake(f.h.ctx, obs, msg))
	noErr(t, f.mgr.journalHostWake(f.h.ctx, obs, msg))
	var sent int
	for _, got := range f.h.ls.sentFor(conv) {
		if got.ClientMessageID == "logical-32" {
			sent++
			if got.Prompt != "original prompt" {
				t.Fatal("idempotency input changed")
			}
		}
	}
	if sent != 1 {
		t.Fatalf("confirmed wake sent %d times", sent)
	}
	// A lost observation after host acceptance is adopted without another send.
	noErr(t, f.mgr.resumeHostWakes(f.h.ctx))
	if f.state().Members["worker"].LastWokenSeq != 32 {
		t.Fatal("missing accepted wake observation")
	}
}
