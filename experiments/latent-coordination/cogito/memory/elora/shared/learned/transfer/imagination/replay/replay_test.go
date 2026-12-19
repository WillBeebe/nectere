package replay

import (
	"crypto/sha256"
	"fmt"
	"os"
	"strings"
	"testing"
)

func TestFrozenRun(t *testing.T) {
	result, err := Verify("../evidence", "")
	if err != nil {
		t.Fatal(err)
	}
	if result.Promote || result.Chess.Reached != 10868 || result.Checkers.Reached != 11701 {
		t.Fatalf("unexpected branch result: %+v", result)
	}
}

func TestPolicy(t *testing.T) {
	src, err := os.ReadFile("policy.fari")
	if err != nil || fmt.Sprintf("%x", sha256.Sum256(src)) != SourceSHA256 {
		t.Fatal("regenerate policy_gen.go from policy.fari")
	}
	for _, n := range []uint64{0, 95, 96, 20000} {
		for b := range uint64(3) {
			for l := range uint64(3) {
				for r := range uint64(3) {
					p, err := NewPosition(n, b, l, r)
					if err != nil {
						t.Fatal(err)
					}
					want := ActionKeep
					if n >= 96 {
						if l > max(b, r) {
							want = ActionDeepenLeader
						}
						if r > max(b, l) {
							want = ActionDeepenRunner
						}
					}
					if got, err := SelectBranch(p); err != nil || got != want {
						t.Fatalf("%v gave %v %v, want %v", p, got, err, want)
					}
				}
			}
		}
	}
	if _, err := NewPosition(20001, 0, 0, 0); err == nil {
		t.Error("accepted support outside training population")
	}
}

func TestRowValidation(t *testing.T) {
	const valid = "4300000 0 0 1 0 -1 0 -1 176 4096 0 1 770 1855 -1"
	if _, err := parse(valid, 4299999, 4312000); err != nil {
		t.Fatal(err)
	}
	for col, bad := range map[int]string{0: "4299999", 1: "2", 2: "-1", 3: "3", 4: "2", 5: "1", 6: "-1", 7: "x", 8: "4097", 9: "4095", 10: "1", 11: "2", 12: "0", 13: "1", 14: "2"} {
		f := strings.Fields(valid)
		f[col] = bad
		if _, err := parse(strings.Join(f, " "), 4299999, 4312000); err == nil {
			t.Errorf("accepted invalid field %d", col)
		}
	}
	if _, err := parse(valid+" 1", 4299999, 4312000); err == nil {
		t.Fatal("accepted trailing field")
	}
}

func TestPairedCoin(t *testing.T) {
	// Both extension choices average a draw in each game. A coin policy
	// has zero variance within this two-seed comparison to memory.
	a := row{result: [3]int{0, 1, -1}, probe: 10, extra: [3]int{0, 20, 30}}
	b := a
	b.result = [3]int{0, -1, 1}
	result := score([]row{a, b}, [9]int{})
	if coin := result.Policies["coin"]; coin.Points != 1 || coin.MeanVisits != 35 || result.Effects["coin"].Tied != 2 || result.Effects["coin"].Margin != 0 {
		t.Fatal("coin must be paired within seed")
	}
}
