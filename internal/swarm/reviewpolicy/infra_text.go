package reviewpolicy

import "github.com/WillBeebe/nectere/v2/internal/faritext"

// Overlap preserves phrases split across two named text inputs.
const maxPhraseOverlap = 64

func evalBlockingDissent(policy string) bool {
	blocking, err := DecideBlockingDissent(DecideBlockingDissentInput{Policy: faritext.Exact(policy)})
	// Failure to evaluate a disagreement must not waive it.
	return err != nil || blocking
}

func evalInfraText(text string, isFailedSafely bool) (ClassifyInfraTextResult, error) {
	in := ClassifyInfraTextInput{IsFailedSafely: isFailedSafely}
	chunks := faritext.Windows(faritext.Substring(text), maxPhraseOverlap)
	var res ClassifyInfraTextResult
	for i, chunk := range chunks {
		in.Text = chunk
		if i > 0 {
			in.PriorCred = res.Cred
			in.PriorToDirect = res.ToDirect
			in.PriorWfci = res.Wfci
			in.PriorWfciCue = res.WfciCue
			in.PriorTimedOut = res.TimedOut
			in.PriorTestExcl = res.TestExcl
			in.PriorCsDirect = res.CsDirect
			in.PriorIdxSoft = res.IdxSoft
			in.PriorDgw = res.Dgw
			in.PriorDgwCue = res.DgwCue
			in.PriorRemDirect = res.RemDirect
			in.PriorRv = res.Rv
			in.PriorRvCue = res.RvCue
			in.PriorRw = res.Rw
			in.PriorRwCue = res.RwCue
			in.PriorQuota = res.Quota
		}
		var err error
		res, err = ClassifyInfraText(in)
		if err != nil {
			return ClassifyInfraTextResult{}, err
		}
	}
	return res, nil
}
