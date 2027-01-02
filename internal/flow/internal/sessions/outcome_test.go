package sessions

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
)

// answering returns an agent double whose Start and Resume both answer got
// and err.
func answering(got port.SessionStarted, err error) *porttest.Agent {
	a := newAgent()
	a.StartFunc = func(context.Context, port.StartSession) (port.SessionStarted, error) { return got, err }
	a.ResumeFunc = func(context.Context, port.ResumeSession) (port.SessionStarted, error) { return got, err }
	return a
}

// TestAgentAnswers checks the outcome or defect each answer of agent's Start
// and Resume gives.
func TestAgentAnswers(t *testing.T) {
	missing, err := core.EncodeCredentialsMissing([]string{"DEPLOY_KEY", "NPM_TOKEN"})
	if err != nil {
		t.Fatal(err)
	}
	notStarted := func(r port.NotStartedReason, names ...string) error {
		return fmt.Errorf("start: %w", &port.NotStartedError{Reason: r, MissingCredentials: names})
	}
	for _, tc := range []struct {
		name   string
		got    port.SessionStarted
		err    error
		want   core.ActionOutcome // Detail is checked to be set for a status other than done
		defect error
	}{
		{name: "started", got: port.SessionStarted{Session: newSession, Run: newRun}, want: core.ActionOutcome{Status: core.StatusDone}},
		{
			name: "unknown", got: port.SessionStarted{Session: newSession, Run: newRun, Unknown: true, UnknownReason: "backend"},
			want: core.ActionOutcome{Status: core.StatusStartUnknown, Cause: "sandbox-backend"},
		},
		{
			name: "no capacity", err: notStarted(port.NotStartedNoCapacity),
			want: core.ActionOutcome{Status: core.StatusNoSandboxPlace, Cause: "sandbox-capacity"},
		},
		{
			name: "backend unreachable", err: notStarted(port.NotStartedBackendUnreachable),
			want: core.ActionOutcome{Status: core.StatusSandboxBackendUnreachable, Cause: "sandbox-backend"},
		},
		{
			name: "credentials missing", err: notStarted(port.NotStartedCredentialsMissing, "NPM_TOKEN", "DEPLOY_KEY", "NPM_TOKEN"),
			want: core.ActionOutcome{Status: core.StatusCredentialsMissing, Data: missing, Cause: "credential:DEPLOY_KEY"},
		},
		{name: "credentials missing without names", err: notStarted(port.NotStartedCredentialsMissing), defect: core.ErrInvalid},
		{
			name: "image unusable", err: notStarted(port.NotStartedImageUnusable),
			want: core.ActionOutcome{Status: core.StatusFailed, NothingStarted: true},
		},
		{
			name: "sandbox unavailable", err: notStarted(port.NotStartedSandboxUnavailable),
			want: core.ActionOutcome{Status: core.StatusFailed, NothingStarted: true},
		},
		{name: "unknown reason", err: notStarted("other"), defect: port.ErrNotStarted},
		{name: "key conflict", err: fmt.Errorf("x: %w", port.ErrKeyConflict), defect: port.ErrKeyConflict},
		{name: "invalid request", err: fmt.Errorf("x: %w", port.ErrInvalidRequest), defect: port.ErrInvalidRequest},
		{name: "unknown session", err: fmt.Errorf("x: %w", port.ErrUnknownSession), defect: port.ErrUnknownSession},
		{name: "other error", err: errors.New("connection reset"), want: core.ActionOutcome{Status: core.StatusStartUnknown}},
	} {
		for _, resume := range []bool{false, true} {
			name := tc.name + "/start"
			brief := core.SessionBrief{Purpose: core.PurposeEngineerCollate}
			if resume {
				name = tc.name + "/resume"
				brief.Session = ids.New[ids.SessionID]()
			}
			t.Run(name, func(t *testing.T) {
				s := newStarter(t, answering(tc.got, tc.err), clocktest.New(t0))
				h, err := s.Handler(core.ActionStartEngineer)
				if err != nil {
					t.Fatal(err)
				}
				o, err := h.Execute(tenantCtx(t), action(t, core.ActionStartEngineer, brief), core.Execution{Key: execKey})
				if tc.defect != nil {
					if !errors.Is(err, tc.defect) {
						t.Errorf("Execute = %+v, %v; want a defect matching %v", o, err, tc.defect)
					}
					return
				}
				if err != nil {
					t.Fatalf("Execute: %v", err)
				}
				if o.Status == core.StatusDone {
					if _, err := core.DecodeSessionStarted(o); err != nil || tc.want.Status != core.StatusDone {
						t.Errorf("outcome %+v, %v; want %+v", o, err, tc.want)
					}
					return
				}
				detail := o.Detail
				o.Detail = ""
				if !reflect.DeepEqual(o, tc.want) || detail == "" {
					t.Errorf("outcome %+v with Detail %q, want %+v with a Detail", o, detail, tc.want)
				}
				if tc.want.Status == core.StatusCredentialsMissing {
					got, err := core.DecodeCredentialsMissing(o)
					if err != nil || !slices.Equal(got.Names, []string{"DEPLOY_KEY", "NPM_TOKEN"}) {
						t.Errorf("missing names %+v, %v", got, err)
					}
				}
			})
		}
	}
}

// TestDetailsCarryNoErrorText checks that an error whose text holds a host
// path reaches a Detail or a returned error's text only as its class.
func TestDetailsCarryNoErrorText(t *testing.T) {
	const path = "/var/lib/deepflow/secret"
	withPath := errors.New("open " + path + ": permission denied")
	brief := core.SessionBrief{Purpose: core.PurposeTriage}
	resume := core.SessionBrief{Purpose: core.PurposeTriage, Session: ids.New[ids.SessionID]()}

	run := func(t *testing.T, agent *porttest.Agent, b core.SessionBrief) (core.ActionOutcome, error) {
		t.Helper()
		h, err := newStarter(t, agent, clocktest.New(t0)).Handler(core.ActionStartTriage)
		if err != nil {
			t.Fatal(err)
		}
		return h.Execute(tenantCtx(t), action(t, core.ActionStartTriage, b), core.Execution{Key: execKey})
	}

	for name, tc := range map[string]struct {
		agent *porttest.Agent
		brief core.SessionBrief
		class string
	}{
		"start error": {answering(port.SessionStarted{}, withPath), brief, "failed"},
		"runs error": {func() *porttest.Agent {
			a := newAgent()
			a.RunsFunc = func(context.Context, *gorm.DB, port.RunQuery) ([]port.RunInfo, error) { return nil, withPath }
			return a
		}(), resume, "failed"},
		"canceled": {answering(port.SessionStarted{}, fmt.Errorf("%s: %w", path, context.Canceled)), brief, "canceled"},
		"not started detail": {answering(port.SessionStarted{}, &port.NotStartedError{
			Reason: port.NotStartedImageUnusable, Detail: path,
		}), brief, ""},
	} {
		t.Run(name, func(t *testing.T) {
			o, err := run(t, tc.agent, tc.brief)
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if o.Detail == "" || strings.Contains(o.Detail, path) || !strings.HasSuffix(o.Detail, tc.class) {
				t.Errorf("Detail %q, want one ending in class %q without the path", o.Detail, tc.class)
			}
		})
	}

	t.Run("defect", func(t *testing.T) {
		_, err := run(t, answering(port.SessionStarted{}, fmt.Errorf("key held at %s: %w", path, port.ErrKeyConflict)), brief)
		if !errors.Is(err, port.ErrKeyConflict) || strings.Contains(err.Error(), path) {
			t.Errorf("Execute error %q, want one matching ErrKeyConflict without the path", err)
		}
	})
}
