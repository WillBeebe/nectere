package cogitamus

import "testing"

func TestResidentTelemetry(t *testing.T) {
	before := Stats()
	if _, _, _, err := Taper(4, 1); err != nil {
		t.Fatal(err)
	}
	ObserveNativeKeep("taper_thinking")
	after := Stats()
	a, b := after.Operations["taper"], before.Operations["taper"]
	if a.SignedRoundTrip.Count-b.SignedRoundTrip.Count != 1 || a.Inference.Count-b.Inference.Count != 1 || after.NativeKeepComparisons["taper_thinking"] != before.NativeKeepComparisons["taper_thinking"]+1 ||
		after.ListenerWeightBytes != 9836 || after.GraphReadoutBytes != 300 || after.InFlight != 0 || after.PeakInFlight < 1 {
		t.Fatalf("unexpected snapshot %+v", after)
	}
}
