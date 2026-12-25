package mcp

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

// ErrPostaInboxNotDelegated is the only answer for a caller without a current
// delegation. It does not say whether Posta is on or has mail.
var ErrPostaInboxNotDelegated = errors.New("invitations are not shared with this conversation; the operator can review them in the inbox")

// PostaInboxView is the redacted summary one delegated conversation may read.
// It has no senders, subjects or message contents.
type PostaInboxView struct {
	Scope   string              `json:"scope"`
	Pending int                 `json:"pending"`
	Counts  map[string]int      `json:"counts"`
	Items   []PostaInboxSummary `json:"items,omitempty"`
}

// PostaInboxSummary describes one sealed invitation without opening it.
type PostaInboxSummary struct {
	EnvelopeID string    `json:"envelope_id"`
	State      string    `json:"state"`
	Profile    string    `json:"profile,omitempty"`
	ExpiresAt  time.Time `json:"expires_at"`
}

// PostaInboxProvider returns the view for a verified conversation, or
// ErrPostaInboxNotDelegated.
type PostaInboxProvider func(ctx context.Context, callerConvID string) (PostaInboxView, error)

var postaInboxProviders sync.Map // *Executor -> PostaInboxProvider

// SetPostaInboxProvider connects the daemon's Posta service. Without one, or
// after nil, every invitation request is refused.
func (e *Executor) SetPostaInboxProvider(p PostaInboxProvider) {
	if p == nil {
		postaInboxProviders.Delete(e)
		return
	}
	postaInboxProviders.Store(e, p)
}

// postaInboxView reports whether a nex_inbox call asks for invitations.
func postaInboxView(args map[string]any) (bool, error) {
	raw, given := args["view"]
	if !given {
		return false, nil
	}
	view, _ := raw.(string)
	switch strings.ToLower(strings.TrimSpace(view)) {
	case "", "questions":
		return false, nil
	case "invitations":
		return true, nil
	default:
		return false, errors.New("view must be questions or invitations")
	}
}

// dispatchPostaInbox serves view=invitations. The list and get actions are also
// open to unverified local callers, exec-token workers and remote operators, so
// this checks the caller again: only a verified local conversation can hold a
// delegation. Nothing here can open or change an invitation.
func (e *Executor) dispatchPostaInbox(ctx context.Context, callerConvID, action string) (any, string, error) {
	if action != "list" {
		return nil, "", errors.New("invitations are list-only here; the operator opens and decides them in the inbox")
	}
	caller := strings.TrimSpace(callerConvID)
	_, isExec := execBoundSwarmFromContext(ctx)
	if caller == "" || isExec || bridgeSessionFromContext(ctx) == caller || activeconv.IsSyntheticConvID(caller) {
		return nil, "", ErrPostaInboxNotDelegated
	}
	p, ok := postaInboxProviders.Load(e)
	if !ok {
		return nil, "", ErrPostaInboxNotDelegated
	}
	view, err := p.(PostaInboxProvider)(ctx, caller)
	if err != nil {
		return nil, "", err
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "Invitations awaiting the operator: %d", view.Pending)
	states := make([]string, 0, len(view.Counts))
	for state := range view.Counts {
		states = append(states, state)
	}
	slices.Sort(states)
	for _, state := range states {
		fmt.Fprintf(&sb, "\n- %s: %d", state, view.Counts[state])
	}
	for _, it := range view.Items {
		fmt.Fprintf(&sb, "\n- [%s] %s expires %s", it.State, it.EnvelopeID, it.ExpiresAt.UTC().Format(time.RFC3339))
	}
	return map[string]any{"invitations": view}, sb.String(), nil
}
