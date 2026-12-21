package commitment

import (
	"fmt"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nexum/v3/nex"
)

// RecoverReportReceiptV3 verifies the existing signed V3 transcript StageReport
// without signing or resubmitting work.
func RecoverReportReceiptV3(protocols *nex.ProtocolV3Store, command lifecycle.ReportCommit, prepared ReportPayloadV3) (ReportReceiptV3, error) {
	if protocols == nil {
		return ReportReceiptV3{}, fmt.Errorf("report recovery requires V3 protocol store")
	}
	rawSpec, rawTranscript, _, _, err := protocols.ExportSignedBytes(command.ProtocolID)
	if err != nil {
		return ReportReceiptV3{}, err
	}
	if len(rawTranscript) == 0 {
		return ReportReceiptV3{}, fmt.Errorf("report recovery has no verified V3 transcript")
	}
	spec, err := nex.DecodeProtocolSpecV3Strict(rawSpec)
	if err != nil {
		return ReportReceiptV3{}, err
	}
	exec, err := nex.DecodeProtocolV3TranscriptStrict(rawTranscript)
	if err != nil {
		return ReportReceiptV3{}, err
	}
	if err := nex.VerifyProtocolV3Transcript(spec, exec); err != nil {
		return ReportReceiptV3{}, err
	}
	specDigest, err := spec.Digest()
	if err != nil {
		return ReportReceiptV3{}, err
	}
	trDigest, err := nex.ComputeProtocolV3TranscriptDigest(spec, exec)
	if err != nil {
		return ReportReceiptV3{}, err
	}
	stageID := prepared.StageID
	if stageID == "" && len(spec.Stages) > 0 {
		stageID = spec.Stages[0].ID
	}
	for _, se := range exec.Stages {
		if se.StageID != stageID || se.Report == nil {
			continue
		}
		rep := se.Report
		if rep.ProtocolID != command.ProtocolID || rep.SpecDigest != specDigest || rep.WorkerID != command.Worker.ID() || rep.Digest != prepared.Digest || rep.Summary != prepared.Summary {
			return ReportReceiptV3{}, fmt.Errorf("report recovery signed V3 stage report binding mismatch")
		}
		return ReportReceiptV3{
			TaskName:     command.TaskName,
			ProtocolID:   command.ProtocolID,
			Generation:   command.Expected.Generation,
			Height:       command.Height,
			ProtocolHead: trDigest,
			StageID:      stageID,
			Report:       cloneStageReport(*rep),
			Payload:      cloneReportPayloadV3(prepared),
		}, nil
	}
	return ReportReceiptV3{}, fmt.Errorf("report recovery has no verified matching stage report")
}
