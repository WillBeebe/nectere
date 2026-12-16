package reviewpolicy

const (
	// maxFariTextBytes matches limits.V1.LiteralBytes enforced by generated
	// Fari 2 Go string-input encoders (2,048 printable ASCII bytes).
	maxFariTextBytes = 2048
	// maxPhraseOverlap exceeds the longest phrase in infra_text.fari (42 bytes
	// for "remote verifier sendusercascademessage failed") so overlapping
	// 2,048-byte windows never split a match across a chunk boundary.
	maxPhraseOverlap = 64
)

func evalBlockingDissent(policy string) bool {
	if len(policy) > maxFariTextBytes {
		// Strings longer than 2,048 bytes cannot equal "", "block", or "block_fast";
		// return the table's wildcard result ("no" / false).
		return false
	}
	in := DefaultDecideBlockingDissentInput()
	in.Policy = sanitizeASCIISubstring(policy)
	got, err := DecideBlockingDissent(in)
	return err == nil && got == "yes"
}

func evalInfraText(text string, isFailedSafely bool) (ClassifyInfraTextResult, error) {
	in := DefaultClassifyInfraTextInput()
	if isFailedSafely {
		in.IsFailedSafely = 1
	}
	sanitized := sanitizeASCIISubstring(text)
	chunks := chunkString(sanitized, maxFariTextBytes, maxPhraseOverlap)
	var res ClassifyInfraTextResult
	for i, chunk := range chunks {
		in.Text = chunk
		if i > 0 {
			in.PriorCred = yesFlag(res.Cred)
			in.PriorToDirect = yesFlag(res.ToDirect)
			in.PriorWfci = yesFlag(res.Wfci)
			in.PriorWfciCue = yesFlag(res.WfciCue)
			in.PriorTimedOut = yesFlag(res.TimedOut)
			in.PriorTestExcl = yesFlag(res.TestExcl)
			in.PriorCsDirect = yesFlag(res.CsDirect)
			in.PriorIdxSoft = yesFlag(res.IdxSoft)
			in.PriorDgw = yesFlag(res.Dgw)
			in.PriorDgwCue = yesFlag(res.DgwCue)
			in.PriorRemDirect = yesFlag(res.RemDirect)
			in.PriorRv = yesFlag(res.Rv)
			in.PriorRvCue = yesFlag(res.RvCue)
			in.PriorRw = yesFlag(res.Rw)
			in.PriorRwCue = yesFlag(res.RwCue)
			in.PriorQuota = yesFlag(res.Quota)
		}
		var err error
		res, err = ClassifyInfraText(in)
		if err != nil {
			return ClassifyInfraTextResult{}, err
		}
	}
	return res, nil
}

// sanitizeASCIISubstring replaces bytes outside printable ASCII (0x20..0x7E)
// with '|', which appears in no phrase in blocking_dissent.fari or infra_text.fari.
func sanitizeASCIISubstring(s string) string {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] > 0x7e {
			b := []byte(s)
			for j := i; j < len(b); j++ {
				if b[j] < 0x20 || b[j] > 0x7e {
					b[j] = '|'
				}
			}
			return string(b)
		}
	}
	return s
}

func chunkString(s string, maxBytes, overlap int) []string {
	if len(s) <= maxBytes {
		return []string{s}
	}
	step := maxBytes - overlap
	var out []string
	for start := 0; start < len(s); start += step {
		end := min(start+maxBytes, len(s))
		out = append(out, s[start:end])
		if end == len(s) {
			break
		}
	}
	return out
}

func yesFlag(s string) uint64 {
	if s == "yes" {
		return 1
	}
	return 0
}
