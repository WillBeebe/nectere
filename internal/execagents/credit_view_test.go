package execagents

import (
	"encoding/json"
	"math"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/compute"
)

func TestCreditViewWireCompatibility(t *testing.T) {
	// Construct via the original package to catch a non-alias migration.
	balance := compute.ReciprocityBalance{PeerParty: "A", Resource: "cpu", LocalAvailable: 1, PeerAvailable: 2, Reserved: 3, InitialLocalLimit: 4, InitialPeerLimit: 5, NetBalance: -6, Seq: 7, ReceiptHead: "h", StateRoot: "r"}
	snapshot := ComputeCreditSnapshot{ReciprocityBalances: []compute.ReciprocityBalance{balance}}
	got, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"available":0,"reciprocity_balances":[{"peer_party":"A","resource":"cpu","local_available":1,"peer_available":2,"reserved":3,"initial_local_limit":4,"initial_peer_limit":5,"net_balance":-6,"seq":7,"receipt_head":"h","state_root":"r"}]}`
	if string(got) != want {
		t.Errorf("Marshal(snapshot) = %s, want %s", got, want)
	}
	var back ComputeCreditSnapshot
	if err := json.Unmarshal([]byte(want), &back); err != nil {
		t.Fatal(err)
	}
	if len(back.ReciprocityBalances) != 1 || back.ReciprocityBalances[0] != balance {
		t.Errorf("decoded balances = %+v, want [%+v]", back.ReciprocityBalances, balance)
	}
	peers := PeerCreditsFromReciprocity([]compute.ReciprocityBalance{balance, {PeerParty: " A ", LocalAvailable: 9}, {PeerParty: "B", LocalAvailable: math.MaxUint64}, {PeerParty: " "}})
	if len(peers) != 2 || peers["A"] != 1 || peers["B"] != math.MaxInt64 {
		t.Errorf("PeerCreditsFromReciprocity = %v, want A:1 and B:MaxInt64", peers)
	}
}
