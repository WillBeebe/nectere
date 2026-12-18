package compute

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/fabrica"
)

func validateMachineUTF8(m fabrica.Machine) error {
	if !utf8.ValidString(m.ID) {
		return errors.New("machine id must be valid UTF-8")
	}
	for k, v := range m.Labels {
		if !utf8.ValidString(k) || !utf8.ValidString(v) {
			return errors.New("machine labels must be valid UTF-8")
		}
	}
	for _, a := range m.Accelerators {
		if !utf8.ValidString(a.Model) {
			return errors.New("machine accelerator model must be valid UTF-8")
		}
	}
	for k := range m.Cost.AccelPerUnitPerSec {
		if !utf8.ValidString(k) {
			return errors.New("machine cost accelerator model must be valid UTF-8")
		}
	}
	return nil
}

func validateRequestUTF8(req Request) error {
	j := req.Job
	r := j.Request
	for _, s := range []string{
		r.RequestID, r.Owner, string(r.Packing),
		j.TaskID, j.Provider, j.Profile, j.Isolation, j.ProfileDigest,
		req.ProtocolID,
		req.Agreement.Schema, req.Agreement.PredecessorDigest, req.Agreement.TermsDigest,
		req.Agreement.ProposalDigest, req.Agreement.AgreementDigest,
		req.Agreement.Terms.Budget.Currency,
		req.Agreement.Terms.CompletionWindow.Earliest, req.Agreement.Terms.CompletionWindow.Latest,
	} {
		if !utf8.ValidString(s) {
			return errors.New("request contains invalid UTF-8")
		}
	}
	for _, s := range j.Outputs {
		if !utf8.ValidString(s) {
			return errors.New("job outputs contain invalid UTF-8")
		}
	}
	if j.Paid != nil {
		if !utf8.ValidString(j.Paid.Account) || !utf8.ValidString(j.Paid.Bucket) {
			return errors.New("job paid allowance contains invalid UTF-8")
		}
	}
	for _, a := range r.Accelerators {
		if !utf8.ValidString(a.Model) {
			return errors.New("accelerator requirement contains invalid UTF-8")
		}
	}
	for k, v := range r.RequiredLabels {
		if !utf8.ValidString(k) || !utf8.ValidString(v) {
			return errors.New("required labels contain invalid UTF-8")
		}
	}
	for k, v := range r.ForbiddenLabels {
		if !utf8.ValidString(k) || !utf8.ValidString(v) {
			return errors.New("forbidden labels contain invalid UTF-8")
		}
	}
	for _, s := range r.AllowedMachines {
		if !utf8.ValidString(s) {
			return errors.New("allowed machines contain invalid UTF-8")
		}
	}
	for _, s := range r.ExcludedMachines {
		if !utf8.ValidString(s) {
			return errors.New("excluded machines contain invalid UTF-8")
		}
	}
	for _, list := range [][]string{
		req.Agreement.Terms.Parties,
		req.Agreement.Terms.DataRegions,
		req.Agreement.Terms.Tools.Allowed,
		req.Agreement.Terms.Tools.Required,
		req.Agreement.Terms.Review.AllowedModes,
		req.Agreement.Terms.Review.RequiredModes,
	} {
		for _, s := range list {
			if !utf8.ValidString(s) {
				return errors.New("agreement terms contain invalid UTF-8")
			}
		}
	}
	for _, a := range req.Agreement.Approvals {
		for _, s := range []string{
			a.Schema, a.PartyID, a.TermsDigest, a.PredecessorDigest,
			a.ProposalDigest, a.ApprovedAt, a.PublicKey, a.Signature,
		} {
			if !utf8.ValidString(s) {
				return errors.New("agreement approval contains invalid UTF-8")
			}
		}
	}
	return nil
}

func canonicalAcceleratorGrants(grants []fabrica.AcceleratorGrant) []fabrica.AcceleratorGrant {
	if len(grants) == 0 {
		return nil
	}
	out := slices.Clone(grants)
	slices.SortFunc(out, func(a, b fabrica.AcceleratorGrant) int {
		if a.Model != b.Model {
			return strings.Compare(a.Model, b.Model)
		}
		if a.VRAMMiB != b.VRAMMiB {
			if a.VRAMMiB < b.VRAMMiB {
				return -1
			}
			return 1
		}
		if a.Count < b.Count {
			return -1
		}
		if a.Count > b.Count {
			return 1
		}
		return 0
	})
	return out
}

func deterministicUnit(machineID, requestID, taskID string, generation uint64, fence int64) string {
	h := sha256.New()
	fmt.Fprintf(h, "%s\x00%s\x00%s\x00%s\x00%d\x00%d",
		unitSigningDomain, machineID, requestID, taskID, generation, fence)
	sum := h.Sum(nil)
	return unitPrefix + hex.EncodeToString(sum[:16]) + unitSuffix
}

func isValidUnit(u string) bool {
	if !strings.HasPrefix(u, unitPrefix) || !strings.HasSuffix(u, unitSuffix) {
		return false
	}
	hexPart := strings.TrimSuffix(strings.TrimPrefix(u, unitPrefix), unitSuffix)
	if len(hexPart) != 32 {
		return false
	}
	for i := 0; i < len(hexPart); i++ {
		c := hexPart[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func machineIsolation(m fabrica.Machine) string {
	if iso := strings.TrimSpace(m.Labels["isolation"]); iso != "" {
		return iso
	}
	return Cooperative
}

func supportsIsolation(m fabrica.Machine, requested string) bool {
	if requested == "" {
		return true
	}
	supported := machineIsolation(m)
	if requested == supported {
		return true
	}
	return requested == Cooperative && supported == Isolated
}

func validateTTLConsistency(r fabrica.ReserveRequest) error {
	if r.TTL < 0 {
		return errors.New("ttl must be non-negative")
	}
	if r.TTL != 0 && r.DurationSeconds != 0 {
		if r.DurationSeconds <= 0 || r.DurationSeconds > math.MaxInt64/int64(time.Second) {
			return errors.New("duration_seconds out of range")
		}
		if r.TTL != time.Duration(r.DurationSeconds)*time.Second {
			return errors.New("conflicting ttl and duration_seconds")
		}
	}
	return nil
}

func ceilSeconds(d time.Duration) (int64, error) {
	if d <= 0 {
		return 0, errors.New("duration must be positive")
	}
	sec := int64(d / time.Second)
	if d%time.Second != 0 {
		if sec == math.MaxInt64 {
			return 0, errors.New("duration overflow")
		}
		sec++
	}
	return sec, nil
}

func normalizeTime(t time.Time) time.Time {
	if t.IsZero() {
		return time.Time{}
	}
	return t.UTC()
}

func canonicalizeRequest(req Request) (Request, []byte, string, error) {
	c := cloneRequest(req)
	c.Job.Deadline = normalizeTime(c.Job.Deadline)
	if c.Job.Paid != nil {
		c.Job.Paid.Reset = normalizeTime(c.Job.Paid.Reset)
	}
	if c.Job.Request.TTL > 0 && c.Job.Request.DurationSeconds == 0 {
		sec, err := ceilSeconds(c.Job.Request.TTL)
		if err != nil {
			return Request{}, nil, "", err
		}
		c.Job.Request.DurationSeconds = sec
	}
	c.Job.Request.TTL = 0

	b, err := json.Marshal(c)
	if err != nil {
		return Request{}, nil, "", err
	}
	sum := sha256.Sum256(b)
	return c, b, "sha256:" + hex.EncodeToString(sum[:]), nil
}

func normalizeDecision(d Decision) Decision {
	out := cloneDecision(d)
	out.Expires = normalizeTime(out.Expires)
	out.Request.Job.Deadline = normalizeTime(out.Request.Job.Deadline)
	if out.Request.Job.Paid != nil {
		out.Request.Job.Paid.Reset = normalizeTime(out.Request.Job.Paid.Reset)
	}
	if out.Request.Job.Request.TTL > 0 && out.Request.Job.Request.DurationSeconds == 0 {
		if sec, err := ceilSeconds(out.Request.Job.Request.TTL); err == nil {
			out.Request.Job.Request.DurationSeconds = sec
		}
	}
	out.Request.Job.Request.TTL = 0
	if len(out.Result) == 0 {
		out.Result = nil
	}
	return out
}

func canonicalMachine(m fabrica.Machine) ([]byte, string, error) {
	c := cloneMachine(m)
	slices.SortFunc(c.Accelerators, func(a, b fabrica.Accelerator) int {
		if a.Model != b.Model {
			return strings.Compare(a.Model, b.Model)
		}
		if a.VRAMMiB != b.VRAMMiB {
			if a.VRAMMiB < b.VRAMMiB {
				return -1
			}
			return 1
		}
		if a.Count < b.Count {
			return -1
		}
		if a.Count > b.Count {
			return 1
		}
		return 0
	})
	if len(c.Labels) == 0 {
		c.Labels = nil
	}
	if len(c.Accelerators) == 0 {
		c.Accelerators = nil
	}
	if len(c.Cost.AccelPerUnitPerSec) == 0 {
		c.Cost.AccelPerUnitPerSec = nil
	}
	b, err := json.Marshal(c)
	if err != nil {
		return nil, "", err
	}
	sum := sha256.Sum256(b)
	return b, "sha256:" + hex.EncodeToString(sum[:]), nil
}

func cloneMachine(m fabrica.Machine) fabrica.Machine {
	if c, ok := any(m).(interface{ Clone() fabrica.Machine }); ok {
		return c.Clone()
	}
	out := m
	if m.Labels != nil {
		out.Labels = make(map[string]string, len(m.Labels))
		for k, v := range m.Labels {
			out.Labels[k] = v
		}
	}
	if m.Accelerators != nil {
		out.Accelerators = slices.Clone(m.Accelerators)
	}
	if m.Cost.AccelPerUnitPerSec != nil {
		out.Cost.AccelPerUnitPerSec = make(map[string]int64, len(m.Cost.AccelPerUnitPerSec))
		for k, v := range m.Cost.AccelPerUnitPerSec {
			out.Cost.AccelPerUnitPerSec[k] = v
		}
	}
	return out
}

func cloneReserveRequest(r fabrica.ReserveRequest) fabrica.ReserveRequest {
	if c, ok := any(r).(interface{ Clone() fabrica.ReserveRequest }); ok {
		return c.Clone()
	}
	out := r
	if r.Accelerators != nil {
		out.Accelerators = slices.Clone(r.Accelerators)
	}
	if r.RequiredLabels != nil {
		out.RequiredLabels = make(map[string]string, len(r.RequiredLabels))
		for k, v := range r.RequiredLabels {
			out.RequiredLabels[k] = v
		}
	}
	if r.ForbiddenLabels != nil {
		out.ForbiddenLabels = make(map[string]string, len(r.ForbiddenLabels))
		for k, v := range r.ForbiddenLabels {
			out.ForbiddenLabels[k] = v
		}
	}
	if r.AllowedMachines != nil {
		out.AllowedMachines = slices.Clone(r.AllowedMachines)
	}
	if r.ExcludedMachines != nil {
		out.ExcludedMachines = slices.Clone(r.ExcludedMachines)
	}
	return out
}

func cloneAllowance(a *Allowance) *Allowance {
	if a == nil {
		return nil
	}
	cp := *a
	return &cp
}

func cloneRequest(req Request) Request {
	out := req
	out.Job.Request = cloneReserveRequest(req.Job.Request)
	if req.Job.Outputs != nil {
		out.Job.Outputs = slices.Clone(req.Job.Outputs)
	}
	out.Job.Paid = cloneAllowance(req.Job.Paid)
	if req.Agreement.Approvals != nil {
		out.Agreement.Approvals = slices.Clone(req.Agreement.Approvals)
	}
	if req.Agreement.Terms.Parties != nil {
		out.Agreement.Terms.Parties = slices.Clone(req.Agreement.Terms.Parties)
	}
	if req.Agreement.Terms.DataRegions != nil {
		out.Agreement.Terms.DataRegions = slices.Clone(req.Agreement.Terms.DataRegions)
	}
	if req.Agreement.Terms.Tools.Allowed != nil {
		out.Agreement.Terms.Tools.Allowed = slices.Clone(req.Agreement.Terms.Tools.Allowed)
	}
	if req.Agreement.Terms.Tools.Required != nil {
		out.Agreement.Terms.Tools.Required = slices.Clone(req.Agreement.Terms.Tools.Required)
	}
	if req.Agreement.Terms.Review.AllowedModes != nil {
		out.Agreement.Terms.Review.AllowedModes = slices.Clone(req.Agreement.Terms.Review.AllowedModes)
	}
	if req.Agreement.Terms.Review.RequiredModes != nil {
		out.Agreement.Terms.Review.RequiredModes = slices.Clone(req.Agreement.Terms.Review.RequiredModes)
	}
	return out
}

func cloneDecision(d Decision) Decision {
	out := d
	out.Request = cloneRequest(d.Request)
	if d.Result != nil {
		out.Result = slices.Clone(d.Result)
	}
	if d.Signature != nil {
		out.Signature = slices.Clone(d.Signature)
	}
	return out
}
