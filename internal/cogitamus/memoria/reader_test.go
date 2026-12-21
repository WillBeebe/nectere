package memoria_test

import (
	"crypto/sha256"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
)

// Memoria's memory.cjs publisher produced these exact snapshots for room test.
// Writer first observed BC -> C twelve times, then second observed BC -> B
// twelve times. The current pointer names the second version.
const (
	first  = "7cd14ecc0c8ea67696f491fdfcd4a08654ec0b91e50cb087bff6e51477417dbf"
	second = "798280f7923e1fa61cb5ec0323d2cb353987d81cbd773138079f26da4bc3b023"
)

func TestPinnedForecasts(t *testing.T) {
	root := os.DirFS("testdata")
	c := "C"
	for _, want := range []memoria.Forecast{
		{Group: "test", Version: first, Writers: 1, Evidence: 12, Counts: [3]int{0, 0, 12},
			Probabilities: [3]float64{1.0 / 15, 1.0 / 15, 13.0 / 15}, Prediction: &c},
		{Group: "test", Version: second, Writers: 2, Evidence: 24, Counts: [3]int{0, 12, 12},
			Probabilities: [3]float64{1.0 / 27, 13.0 / 27, 13.0 / 27}},
	} {
		r, err := memoria.Open(root, "test", want.Version)
		if err != nil {
			t.Fatal(err)
		}
		got, err := r.Query(1, 2)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("BC forecast %+v, want %+v, err %v", got, want, err)
		}
		empty, err := r.Query(2, 1)
		if err != nil || empty.Evidence != 0 || empty.Prediction != nil ||
			empty.Probabilities != [3]float64{1.0 / 3, 1.0 / 3, 1.0 / 3} {
			t.Fatalf("unseen CB forecast %+v, err %v", empty, err)
		}
	}
}

func TestReaderRequiresValidPinAndContext(t *testing.T) {
	root := os.DirFS("testdata")
	for _, pin := range []string{"", "current", strings.ToUpper(first), strings.Repeat("0", 64)} {
		if _, err := memoria.Open(root, "test", pin); err == nil {
			t.Errorf("accepted missing or invalid pin %q", pin)
		}
	}
	if _, err := memoria.Open(root, "../test", first); err == nil {
		t.Error("accepted invalid room")
	}
	r, err := memoria.Open(root, "test", first)
	if err != nil {
		t.Fatal(err)
	}
	for _, xy := range [][2]int{{-1, 0}, {3, 0}, {0, -1}, {0, 3}} {
		if _, err := r.Query(xy[0], xy[1]); err == nil {
			t.Errorf("accepted invalid context %v", xy)
		}
	}
	for _, uninitialized := range []*memoria.Reader{nil, {}} {
		if _, err := uninitialized.Query(1, 2); err == nil {
			t.Error("accepted uninitialized reader")
		}
	}
}

func TestRejectDamagedSnapshots(t *testing.T) {
	raw, err := os.ReadFile("testdata/test/" + first + ".json")
	if err != nil {
		t.Fatal(err)
	}
	// Swap two valid outcome cells under the original pin.
	swapped := strings.Replace(string(raw), ",12,0,", ",0,12,", 1)
	root := fstest.MapFS{"test/" + first + ".json": {Data: []byte(swapped)}}
	if _, err := memoria.Open(root, "test", first); err == nil {
		t.Fatal("accepted altered counts under the original pin")
	}

	// Re-pin each invalid document so it reaches the schema and evidence checks.
	for _, tc := range []struct{ name, from, to string }{
		{"malformed", "{", "["},
		{"room", `"test"`, `"other"`},
		{"schema", "tell-abc-v1", "tell-abc-v2"},
		{"registry", `"registry":"7`, `"registry":"z`},
		{"previous", "null", `"bad"`},
		{"duplicate", `"writers":1`, `"writers":1,"writers":1`},
		{"unknown", "{", `{"extra":0,`},
		{"null", "[0,", "[null,"},
		{"missing cell", "[0,", "["},
		{"negative", ",12,0,", ",13,-1,"},
		{"inconsistent total", ",12,", ",11,"},
		{"oversized", "{", "{" + strings.Repeat(" ", 4096)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := strings.Replace(string(raw), tc.from, tc.to, 1)
			pin := fmt.Sprintf("%x", sha256.Sum256([]byte(bad)))
			root := fstest.MapFS{"test/" + pin + ".json": {Data: []byte(bad)}}
			if _, err := memoria.Open(root, "test", pin); err == nil {
				t.Fatalf("accepted %s snapshot", tc.name)
			}
		})
	}
}
