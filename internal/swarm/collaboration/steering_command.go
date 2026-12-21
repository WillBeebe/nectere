package collaboration

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

type PreparedSteer struct {
	Directive     nex.SteerDirective
	Content       string
	Payload       []byte
	ExpectedEpoch uint64
}

func PrepareSteer(req SteerRequest, action, callerName, callerRole string, epoch uint64, directives []PersistedSteerDirective) (*PreparedSteer, error) {
	var callerMem *model.MemberRecord
	if strings.EqualFold(strings.TrimSpace(callerRole), model.RoleCoordinator) {
		callerMem = &model.MemberRecord{Name: callerName, Role: model.RoleCoordinator, State: model.MemberStateWorking}
	}
	return PrepareMemberSteer(req, action, callerMem, callerName, callerRole, epoch, directives)
}

func PrepareMemberSteer(req SteerRequest, action string, caller *model.MemberRecord, callerName, callerRole string, epoch uint64, directives []PersistedSteerDirective) (*PreparedSteer, error) {
	if req.Layer != nil && *req.Layer == 0 {
		return nil, fmt.Errorf("%w: Layer 0 constitutional rules are immutable", nex.ErrConstitutionalLock)
	}
	normRole := strings.ToLower(strings.TrimSpace(callerRole))
	if normRole != model.RoleCoordinator {
		if !CanIssueSteerDirective(caller) {
			return nil, fmt.Errorf("%w: caller @%s (role=%s) is not an authorized steering authority (non-coordinator operators require %q permission)", nex.ErrSteerUnauthorized, callerName, callerRole, model.PermitSteer)
		}
	} else if caller != nil && caller.State == model.MemberStateKilled {
		return nil, fmt.Errorf("%w: caller @%s (role=%s) is killed", nex.ErrSteerUnauthorized, callerName, callerRole)
	}
	var layer int
	var op, dirID, content, payloadSHA string
	var payloadBytes []byte
	nextEpoch := epoch + 1

	if action == "set" {
		if req.Layer == nil {
			return nil, fmt.Errorf("%w: layer (1..5) is required for nex_steer set", nex.ErrSteerDirective)
		}
		if layer = *req.Layer; layer == 0 {
			return nil, fmt.Errorf("%w: Layer 0 constitutional rules are immutable", nex.ErrConstitutionalLock)
		}
		if layer < 1 || layer > 5 {
			return nil, fmt.Errorf("%w: layer must be 1..5 (got %d)", nex.ErrSteerDirective, layer)
		}
		op = cmp.Or(strings.ToLower(strings.TrimSpace(req.Op)), nex.SteerAppend)
		if op != nex.SteerAppend && op != nex.SteerReplace {
			return nil, fmt.Errorf("%w: op for set must be %q or %q (got %q)", nex.ErrSteerDirective, nex.SteerAppend, nex.SteerReplace, op)
		}
		if strings.TrimSpace(req.Content) == "" {
			return nil, fmt.Errorf("%w: content is required for nex_steer set", nex.ErrSteerPayload)
		}
		dirID = cmp.Or(model.SanitizeName(req.DirectiveID), fmt.Sprintf("steer-l%d-e%d", layer, nextEpoch))
		content, payloadBytes = req.Content, []byte(req.Content)
		sum := sha256.Sum256(payloadBytes)
		payloadSHA = hex.EncodeToString(sum[:])
	} else {
		op, dirID = nex.SteerRevoke, model.SanitizeName(req.DirectiveID)
		if dirID == "" {
			return nil, fmt.Errorf("%w: directive_id is required for nex_steer revoke", nex.ErrSteerDirective)
		}
		if req.Layer != nil {
			layer = *req.Layer
		} else {
			for i := len(directives) - 1; i >= 0; i-- {
				if d := directives[i].Signed.Directive; d.DirectiveID == dirID && d.Layer > 0 {
					layer = d.Layer
					break
				}
			}
		}
		if layer == 0 {
			return nil, fmt.Errorf("%w: layer (1..5) could not be inferred for directive_id %q", nex.ErrSteerDirective, dirID)
		}
		if layer < 1 || layer > 5 {
			return nil, fmt.Errorf("%w: layer must be 1..5 (got %d)", nex.ErrSteerDirective, layer)
		}
	}

	if normRole != model.RoleCoordinator {
		if layer < 3 || layer > 5 {
			return nil, fmt.Errorf("%w: non-coordinator operator @%s is capped strictly to steering layers 3..5 (L1..L2 are coordinator-only, got layer=%d)", nex.ErrSteerUnauthorized, callerName, layer)
		}
		for i := len(directives) - 1; i >= 0; i-- {
			d := directives[i].Signed.Directive
			if d.DirectiveID != dirID {
				continue
			}
			if d.Op != nex.SteerRevoke && d.Layer > 0 && d.Layer < 3 {
				return nil, fmt.Errorf("%w: non-coordinator operator @%s cannot modify or revoke coordinator L%d directive %q", nex.ErrSteerUnauthorized, callerName, d.Layer, dirID)
			}
			break
		}
	}
	var sel nex.SteerSelector
	if req.Selector != nil {
		sel = req.Selector.ToNex()
	}
	d := nex.SteerDirective{
		DirectiveID: dirID, Epoch: nextEpoch, Layer: layer, Op: op, Selector: sel,
		Reason: strings.TrimSpace(req.Reason), RatificationProtocolID: strings.TrimSpace(req.RatificationProtocolID),
	}
	if action == "set" {
		d.Priority, d.PayloadSHA256, d.TTLTurns, d.ExpiresHeight = req.Priority, payloadSHA, req.TTLTurns, req.ExpiresHeight
	}
	return &PreparedSteer{d, content, payloadBytes, epoch}, nil
}

// ApplySteer accepts only the receipt for this epoch and applies no I/O or callbacks.
func ApplySteer(st *model.SwarmSnapshot, prepared *PreparedSteer, signed nex.SignedSteerDirective, authorities []nex.SteerAuthority, author string, now time.Time) (*PersistedSteerDirective, error) {
	if prepared == nil || st.SteeringEpoch != prepared.ExpectedEpoch {
		return nil, fmt.Errorf("steering epoch changed before commit")
	}
	expected := prepared.Directive
	expected.Issuer = signed.Directive.Issuer
	if nex.Hash(expected) != nex.Hash(signed.Directive) {
		return nil, fmt.Errorf("steering receipt does not bind prepared directive")
	}
	if err := nex.VerifySteerDirective(signed, authorities, st.Height, prepared.Payload); err != nil {
		return nil, err
	}
	// Neither the caller's receipt nor the returned view may retain mutable
	// selector/signature slices belonging to the authoritative snapshot.
	persisted := model.ClonePersistedSteerDirectives([]PersistedSteerDirective{{Signed: signed, Content: prepared.Content, Author: author, CreatedAt: now}})[0]
	st.SteeringDirectives = append(st.SteeringDirectives, persisted)
	st.SteeringEpoch, st.UpdatedAt = signed.Directive.Epoch, now
	result := model.ClonePersistedSteerDirectives([]PersistedSteerDirective{persisted})[0]
	return &result, nil
}
