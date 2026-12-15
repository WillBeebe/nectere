package crossover

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"
)

const recognitionGrid = `{"rows":[
{"model":"x","profile":"red","to":"y","first":"AA","repeat":"AA","swap":"AA","mirror":"BB"},
{"model":"x","profile":"blue","to":"z","first":"AA","repeat":"AA","swap":"AA","mirror":"BB"},
{"model":"y","profile":"red","to":"z","first":"BB","repeat":"BB","swap":"BB","mirror":"AA"},
{"model":"y","profile":"blue","to":"x","first":"BB","repeat":"BB","swap":"BB","mirror":"AA"},
{"model":"z","profile":"red","to":"x","first":"AA","repeat":"AA","swap":"AA","mirror":"BB"},
{"model":"z","profile":"blue","to":"y","first":"BB","repeat":"BB","swap":"BB","mirror":"AA"}
],"profiles":["red","blue"],"models":["y","z","x"]}`

func checkRecognition(t *testing.T, s RecognitionScore, valid int, top, chance, same, other float64) {
	t.Helper()
	if s.Valid != valid || s.Scheduled != 6 {
		t.Fatal("unexpected denominator", s.Valid, s.Scheduled)
	}
	values := []*float64{s.TopOne, s.Chance, s.SameProfile, s.OtherProfile}
	for i, want := range []float64{top, chance, same, other} {
		if values[i] == nil {
			t.Fatal("missing result")
		}
		if got := *values[i]; math.Abs(got-want) > 1e-12 {
			t.Errorf("metric %d: got %g, want %g", i, got, want)
		}
	}
}

func TestRecognitionRecipientPools(t *testing.T) {
	// Both x and y have identical choices within the source, but every
	// recipient has one AA and one BB. Comparing against the wrong model
	// would give the same top-one rate for swap and repeat.
	r, err := Recognition(strings.NewReader(recognitionGrid))
	if err != nil {
		t.Fatal(err)
	}
	checkRecognition(t, r.Swap, 6, 1, 0.5, 1, 0)
	checkRecognition(t, r.Repeat, 6, 2.0/3, 0.5, 1, 2.0/3)
	checkRecognition(t, r.Mirror, 6, 1.0/3, 0.5, 0, 1.0/3)
	b, err := json.Marshal(r)
	if err != nil || strings.Contains(string(b), "blue") || strings.Contains(string(b), "AA") {
		t.Fatal("private inputs in result")
	}
}

func TestRecognitionMissing(t *testing.T) {
	raw := `{"models":["x","y"],"profiles":["1","2","3"],"rows":[
{"model":"x","profile":"1","to":"y","first":"AA","repeat":"AA","swap":"AA","mirror":"--"},
{"model":"x","profile":"2","to":"y","first":"--","repeat":"AA","swap":"--","mirror":"AA"},
{"model":"x","profile":"3","to":"y","first":"--","repeat":"AB","swap":"--","mirror":"--"},
{"model":"y","profile":"1","to":"x","first":"AA","repeat":"AB","swap":"--","mirror":"--"},
{"model":"y","profile":"2","to":"x","first":"BB","repeat":"BB","swap":"--","mirror":"--"},
{"model":"y","profile":"3","to":"x","first":"BB","repeat":"--","swap":"--","mirror":"--"}
]}`
	r, err := Recognition(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	// X has one query with three candidates. Y has two, each against two.
	checkRecognition(t, r.Repeat, 3, 5.0/6, 4.0/9, 5.0/6, 5.0/12)
	empty := RecognitionScore{Scheduled: 6}
	if r.Swap != empty || r.Mirror != empty {
		t.Fatal("singleton pool scored")
	}
	b, _ := json.Marshal(r.Swap)
	if strings.Count(string(b), "null") != 4 {
		t.Fatal("undefined rates must be null")
	}
}

func TestRecognitionInvalid(t *testing.T) {
	for _, edit := range [][2]string{
		{`"to":"y"`, `"to":"x"`}, {`"to":"y"`, `"to":"z"`}, {`"to":"y"`, `"to":"q"`},
		{`"profile":"red"`, `"profile":"blue"`}, {`"model":"x"`, `"model":"q"`},
		{`"first":"AA"`, `"first":"A-"`}, {`"repeat":"AA"`, `"repeat":"--A"`}, {`"swap":"AA"`, `"swap":"A"`},
		{`"mirror":"BB"`, `"mirror":"--","mirr\u006fr":"BB"`}, {`"to":"y",`, ``}, {`"first":"AA",`, ``},
		{`"swap":"AA"`, `"swap":null`}, {`"red"`, `0`}, {`"AA"`, `"AB","extra":"x"`},
		{`"repeat":"AA"`, `"repeat":"HA"`}, {`"first":"AA"`, `"first":"aa"`},
		{`"profiles"`, `"Profiles"`}, {`"red","blue"`, `"red","red"`}, {`"models"`, `"models":["x"],"models"`},
		{`"x"]}`, `"x"]}{}`}, {`"blue"`, `"\ud800"`},
	} {
		raw := strings.Replace(recognitionGrid, edit[0], edit[1], 1)
		if raw == recognitionGrid {
			t.Fatal("missed mutation", edit)
		}
		r, err := Recognition(strings.NewReader(raw))
		if err == nil || r != (RecognitionReport{}) || strings.Contains(err.Error(), "blue") {
			t.Fatalf("invalid panel accepted or leaked %v", edit)
		}
	}
}

func TestRecognitionWorkLimit(t *testing.T) {
	for _, tc := range []struct {
		profiles, width int
		ok              bool
	}{
		{1, 1, true}, {2, 256, true}, {2, 257, false}, {578, 1, false}, {361, 256, false},
	} {
		rows := []map[string]string{}
		profiles := make([]string, tc.profiles)
		b := strings.Repeat("A", tc.width)
		for i := range profiles {
			profiles[i] = fmt.Sprint(i)
			for _, m := range []string{"xy", "yx"} {
				rows = append(rows, map[string]string{"model": m[:1], "to": m[1:], "profile": profiles[i], "first": b, "repeat": b, "swap": b, "mirror": b})
			}
		}
		doc, err := json.Marshal(map[string]any{"models": []string{"x", "y"}, "profiles": profiles, "rows": rows})
		if err != nil {
			t.Fatal(err)
		}
		_, err = Recognition(strings.NewReader(string(doc)))
		if (err == nil) != tc.ok {
			t.Fatalf("unexpected work limit for %+v: %v", tc, err)
		}
	}
}
