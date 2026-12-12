package commitment

import (
	"fmt"
	"reflect"

	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

// RecoverReportReceipt verifies the existing deterministic event without signing
// or resubmitting work. Resource accounting is checked against the signed spec.
func RecoverReportReceipt(protocols *nex.ProtocolStore, command lifecycle.ReportCommit, prepared nex.WorkReport) (lifecycle.ReportReceipt, error) {
	if protocols == nil {
		return lifecycle.ReportReceipt{}, fmt.Errorf("report recovery requires protocol store")
	}
	bundle, err := protocols.Export(command.ProtocolID)
	if err != nil {
		return lifecycle.ReportReceipt{}, err
	}
	prepared = cloneReport(prepared)
	if len(bundle.Spec.Resources) > 0 {
		prepared.Resources = make([]nex.ResourceUse, 0, len(bundle.Spec.Resources))
		for _, limit := range bundle.Spec.Resources {
			used := uint64(0)
			if limit.Resource == "tokens" {
				used = min(command.TokenTotal, limit.Maximum)
			}
			prepared.Resources = append(prepared.Resources, nex.ResourceUse{Resource: limit.Resource, Used: used})
		}
	}
	id := model.SanitizeName(fmt.Sprintf("report-%s-g%d", command.TaskName, command.Expected.Generation))
	for i, event := range bundle.Events {
		cmd := event.Command
		if cmd.RequestID != id {
			continue
		}
		if cmd.ProtocolID != command.ProtocolID || cmd.Action != "report" || cmd.Actor != command.Worker.ID() || cmd.GrantID != "worker" || cmd.Scope != command.Scope || cmd.Height != command.Height || cmd.Head != command.Expected.ProtocolHead || bundle.Spec.Generation != command.Expected.Generation || cmd.Report == nil || !reflect.DeepEqual(*cmd.Report, prepared) {
			return lifecycle.ReportReceipt{}, fmt.Errorf("report recovery signed command binding mismatch")
		}
		prefix := nex.ProtocolBundle{Spec: bundle.Spec, Events: bundle.Events[:i+1]}
		if _, err := nex.VerifyProtocolBundle(prefix, command.ProtocolID, event.ReceiptHash); err != nil {
			return lifecycle.ReportReceipt{}, err
		}
		return lifecycle.ReportReceipt{TaskName: command.TaskName, ProtocolID: command.ProtocolID, Generation: command.Expected.Generation, Height: command.Height, Report: cloneReport(*cmd.Report), ProtocolHead: event.ReceiptHash}, nil
	}
	return lifecycle.ReportReceipt{}, fmt.Errorf("report recovery has no verified matching protocol event")
}
