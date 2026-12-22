package experience

import (
	"os"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

// Room is deliberately distinct from the planner verification and game rooms.
// Axis A describes write scope, B counts dependencies. Outcomes measure the
// first claim to the final report, conditional on eventual task acceptance.
const Room = "task-elapsed-v1"

// Context uses only fields available before the first claim.
func Context(readOnly bool, owned, upstream int) (int, int) {
	a := 1
	if readOnly {
		a = 0
	} else if owned > 0 {
		a = 2
	}
	return a, min(2, max(0, upstream))
}

// Model is frozen for the life of a swarm. Training consists of updating
// sufficient statistics, with no retained task text or network requests.
type Model struct {
	version               string
	starter               *startermemoria.StarterBundle
	starterDigest         string
	starterPayloadDigest  string
	starterVersion        string
	starterSource         string
	starterSchemaVersion  string
	starterEnv            startermemoria.CompatEnv
	starterCfg            startermemoria.BlendConfig
	starterErr            error
	starterReason         startermemoria.AbstainReason
	starterNow            time.Time
	cells                 [9][3]int
	total                 [3]int
	starterDisabled       bool
	starterShiftDecay     bool
	starterSigned         bool
}

type Forecast struct {
	Counts                [3]int // exact outcomes in this cell, available for offline fitting
	Version               string
	Samples, Evidence     int
	Probabilities, Global [3]float64
}

// Load opens a specific publication. An explicit empty pin is the cold model.
func Load(dir, version string) (*Model, error) {
	m := &Model{version: version}
	if version == "" {
		return m, nil
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	reader, err := memoria.Open(root.FS(), Room, version)
	if err != nil {
		return nil, err
	}
	for i := range m.cells {
		q, err := reader.Query(i/3, i%3)
		if err != nil {
			return nil, err
		}
		m.cells[i] = q.Counts
		for k, n := range q.Counts {
			m.total[k] += n
		}
	}
	return m, nil
}

// Forecast backs a sparse context off to the population's frequencies with
// the weight of one batch. Global uses Memoria's symmetric unit prior.
func (m *Model) Forecast(a, b int) Forecast {
	if m == nil || a < 0 || a > 2 || b < 0 || b > 2 {
		return Forecast{}
	}
	c := m.cells[3*a+b]
	f := Forecast{Version: m.version, Samples: m.total[0] + m.total[1] + m.total[2], Evidence: c[0] + c[1] + c[2]}
	f.Counts = c
	for i, n := range c {
		f.Global[i] = float64(m.total[i]+1) / float64(f.Samples+3)
		f.Probabilities[i] = (float64(n) + 12*f.Global[i]) / float64(f.Evidence+12)
	}
	return f
}
