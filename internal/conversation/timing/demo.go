package timing

import (
	"context"
	"fmt"
	"os"
	"time"

	rt "github.com/WillBeebe/fari/wire/fari5/runtime"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// Report contains only the checked answers, resource counters, and counts
// read back from the manager and TurnLoop. The media is never part of it.
type Report struct {
	ProgramSHA256, InterfaceSHA256 string
	Preview, Correction, Final     rt.Reply
	Holds, VerifiedCheckpoints     int
	TaskStatus                     string
	ReplayRejected                 bool
}

// Demo is an explicit grant for one action in a brand new temporary graph.
func Demo(ctx context.Context) (Report, error) {
	var report Report
	dir, err := os.MkdirTemp("", "nectere-timing-*")
	if err != nil {
		return report, err
	}
	defer os.RemoveAll(dir)
	g, err := openGraph(ctx, dir, "")
	if err != nil {
		return report, err
	}
	defer g.manager.Close()
	p, err := NewPair()
	if err != nil {
		return report, err
	}
	defer p.Close()
	a, err := g.prepare(p, time.Now().Add(time.Duration(Contract().DeadlineMS)*time.Millisecond))
	if err != nil {
		return report, err
	}
	report.ProgramSHA256, report.InterfaceSHA256 = a.source, a.iface
	for _, stage := range []struct {
		run  func() (Evidence, error)
		out  *rt.Reply
		want string
	}{{p.Preview, &report.Preview, "no"}, {p.Correct, &report.Correction, "yes"}} {
		draft, err := stage.run()
		if err != nil {
			return report, err
		}
		*stage.out = draft.Reply()
		if stage.out.Status != "preview" || stage.out.Verdict != stage.want || g.apply(ctx, p, a, draft) != errDenied {
			return report, fmt.Errorf("unexpected preview %s/%s", stage.out.Status, stage.out.Verdict)
		}
	}
	final, err := p.Finish()
	if err != nil {
		return report, err
	}
	report.Final = final.Reply()
	if err := g.apply(ctx, p, a, final); err != nil {
		return report, err
	}
	report.ReplayRejected = g.apply(ctx, p, a, final) == errDenied
	report.Holds, report.VerifiedCheckpoints, err = g.verify(ctx, a.binding)
	if err != nil {
		return report, err
	}
	if snap, ok := g.manager.GetSwarmReadOnly(g.id); ok && snap.Tasks[target] != nil {
		report.TaskStatus = snap.Tasks[target].Status
	}
	if !report.ReplayRejected || report.Holds != 1 || report.VerifiedCheckpoints != 1 || report.TaskStatus != swarm.TaskStatusWaitingHold {
		return report, fmt.Errorf("unexpected edit or checkpoint count")
	}
	return report, nil
}
