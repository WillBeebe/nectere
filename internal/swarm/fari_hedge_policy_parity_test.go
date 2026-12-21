package swarm

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
)

func refHedgeScreen(sound, floor uint64) (ruling, reason string) {
	if sound > 100 {
		return "deny", "line 7: expect sound between 0% and 100% failed: sound out of range"
	}
	if sound < floor {
		return "deny", "judged unsound"
	}
	return "defer", "worth ranking"
}

func refHedgeTriage(survivors, nobody, done, lead, depthLeft, widenAt, stop, clear uint64) (ruling, val string) {
	if nobody > 100 || done > 100 || lead > 100 {
		return "escalate", "caller"
	}
	var verdict string
	switch {
	case survivors == 0:
		verdict = "widen"
	case nobody >= widenAt:
		verdict = "widen"
	case done >= stop:
		verdict = "stop"
	case lead >= clear:
		verdict = "refine"
	default:
		verdict = "split"
	}
	switch {
	case verdict == "stop":
		return "grant", "top"
	case verdict == "widen" && depthLeft == 0:
		return "escalate", "caller"
	case depthLeft == 0:
		return "defer", "top"
	case verdict == "widen":
		return "escalate", "next-tier"
	case verdict == "refine":
		return "defer", "top"
	default:
		return "defer", "keep"
	}
}

func TestFariHedgePolicy_ManifestDigestAndSemanticsParity(t *testing.T) {
	src, err := os.ReadFile("fari_hedge_policy.fari")
	if err != nil {
		t.Fatalf("read fari_hedge_policy.fari: %v", err)
	}
	gen, err := os.ReadFile("fari_hedge_policy_gen.go")
	if err != nil {
		t.Fatalf("read fari_hedge_policy_gen.go: %v", err)
	}
	if err := faribuild.CheckGenerated("swarm", src, gen); err != nil {
		t.Fatalf("CheckGenerated(fari_hedge_policy): %v", err)
	}
	targets, err := faribuild.LoadManifest("fari_hedge_policy.fari.gen.json")
	if err != nil {
		t.Fatalf("LoadManifest(fari_hedge_policy.fari.gen.json): %v", err)
	}
	if len(targets) != 1 || targets[0].Func != "HedgePolicy" || filepath.Base(targets[0].OutputPath) != "fari_hedge_policy_gen.go" {
		t.Fatalf("unexpected manifest targets: %+v", targets)
	}
	if err := faribuild.VerifyDigest(targets[0]); err != nil {
		t.Fatalf("VerifyDigest: %v", err)
	}

	defScreen := DefaultHedgePolicyScreenInput()
	if defScreen.Sound != 0 || defScreen.Floor != 40 {
		t.Fatalf("unexpected DefaultHedgePolicyScreenInput: %+v", defScreen)
	}
	for _, floor := range []uint64{0, 20, 40, 60, 100} {
		for _, sound := range []uint64{0, 19, 20, 39, 40, 41, 59, 60, 99, 100, 101, 255} {
			got, err := HedgePolicyScreen(HedgePolicyScreenInput{Sound: sound, Floor: floor})
			if err != nil {
				t.Fatalf("HedgePolicyScreen(%d,%d) err: %v", sound, floor, err)
			}
			wantRuling, wantReason := refHedgeScreen(sound, floor)
			if got.Ruling != wantRuling || got.Reason != wantReason {
				t.Fatalf("HedgePolicyScreen(%d,%d) = (%q,%q), want (%q,%q)",
					sound, floor, got.Ruling, got.Reason, wantRuling, wantReason)
			}
		}
	}

	defTriage := DefaultHedgePolicyTriageInput()
	if defTriage.WidenAt != 50 || defTriage.Stop != 80 || defTriage.Clear != 25 {
		t.Fatalf("unexpected DefaultHedgePolicyTriageInput: %+v", defTriage)
	}
	thresholds := [][3]uint64{{50, 25, 80}, {60, 15, 90}, {35, 40, 70}}
	for _, th := range thresholds {
		for _, survivors := range []uint64{0, 1, 2, 5} {
			for _, nobody := range []uint64{0, 34, 35, 49, 50, 51, 59, 60, 100, 101} {
				for _, lead := range []uint64{0, 14, 15, 24, 25, 26, 39, 40, 100, 101} {
					for _, done := range []uint64{0, 69, 70, 79, 80, 81, 89, 90, 100, 101} {
						for _, depthLeft := range []uint64{0, 1, 3} {
							in := HedgePolicyTriageInput{
								Survivors: survivors,
								Nobody:    nobody,
								Done:      done,
								Lead:      lead,
								DepthLeft: depthLeft,
								WidenAt:   th[0],
								Clear:     th[1],
								Stop:      th[2],
							}
							got, err := HedgePolicyTriage(in)
							if err != nil {
								t.Fatalf("HedgePolicyTriage(%+v) err: %v", in, err)
							}
							wantRuling, wantVal := refHedgeTriage(survivors, nobody, done, lead, depthLeft, th[0], th[2], th[1])
							if got.Ruling != wantRuling || got.Value != wantVal {
								t.Fatalf("HedgePolicyTriage(%+v) = (%q,%q), want (%q,%q)",
									in, got.Ruling, got.Value, wantRuling, wantVal)
							}
						}
					}
				}
			}
		}
	}
}
