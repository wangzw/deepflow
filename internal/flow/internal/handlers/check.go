package handlers

import (
	"context"
	"fmt"

	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/credentials"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// CheckHandler executes check-credentials actions: it asks exec which of the
// action's credential names cannot be used and returns them as the outcome's
// data. It handles names only, never a value.
type CheckHandler struct{ exec port.Exec }

// NewCheckHandler returns the handler over e.
func NewCheckHandler(e port.Exec) *CheckHandler { return &CheckHandler{exec: e} }

// Kind implements core.Handler.
func (*CheckHandler) Kind() core.ActionKind { return core.ActionCheckCredentials }

// Recheck implements core.Handler; the kind starts no session, so it is
// always due.
func (*CheckHandler) Recheck(*core.Snapshot, core.Action) (bool, error) { return true, nil }

// Execute implements core.Handler. Done carries the missing names, none when
// every name can be used. A failure of exec is a failed outcome whose Detail
// is the class of the error; a payload that names nothing is a defect of the
// rule that built the action and comes back as an error.
func (h *CheckHandler) Execute(ctx context.Context, a core.Action, _ core.Execution) (core.ActionOutcome, error) {
	list, err := credentials.DecodeCheck(a)
	if err != nil {
		return core.ActionOutcome{}, fmt.Errorf("flow handlers: check-credentials payload: %w", err)
	}
	missing, err := h.exec.CheckCredentials(ctx, list)
	if err != nil {
		return core.ActionOutcome{Status: core.StatusFailed, Detail: "reading the credential directory: " + errclass.Of(err)}, nil
	}
	names := make([]string, 0, len(missing))
	for _, m := range missing {
		names = append(names, m.Name)
	}
	data, err := credentials.EncodeCheckResult(names)
	if err != nil {
		return core.ActionOutcome{}, fmt.Errorf("flow handlers: check-credentials data: %w", err)
	}
	return core.ActionOutcome{Status: core.StatusDone, Data: data}, nil
}
