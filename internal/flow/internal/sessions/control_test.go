package sessions

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
)

func TestStopRunHandler(t *testing.T) {
	const path = "/var/lib/deepflow/run"
	session := ids.New[ids.SessionID]()
	run := ids.New[ids.RunID]()

	for name, tc := range map[string]struct {
		err    error
		status core.ActionStatus
		class  string
	}{
		"stopped":         {nil, core.StatusDone, ""},
		"unknown run":     {fmt.Errorf("%s: %w", path, port.ErrUnknownRun), core.StatusFailed, "failed"},
		"other error":     {errors.New("open " + path), core.StatusFailed, "failed"},
		"canceled":        {fmt.Errorf("%s: %w", path, context.Canceled), core.StatusFailed, "canceled"},
		"deadline passed": {context.DeadlineExceeded, core.StatusFailed, "deadline"},
	} {
		t.Run(name, func(t *testing.T) {
			agent := &porttest.Agent{RequestStopFunc: func(context.Context, ids.RunID) error { return tc.err }}
			h, err := NewStopRun(agent)
			if err != nil {
				t.Fatal(err)
			}
			if h.Kind() != core.ActionStopRun {
				t.Errorf("Kind %s", h.Kind())
			}
			// A service-level action has no project.
			o, err := h.Execute(tenantCtx(t), core.StopRunAction("", session, run), core.Execution{Key: execKey})
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if o.Status != tc.status || o.Uncounted || o.Cause != "" {
				t.Errorf("outcome %+v, want status %s, counted, no cause", o, tc.status)
			}
			if tc.class != "" && (strings.Contains(o.Detail, path) || !strings.HasSuffix(o.Detail, tc.class)) {
				t.Errorf("Detail %q, want one ending in %q without the path", o.Detail, tc.class)
			}
			got := calls[ids.RunID](agent, "RequestStop")
			if len(got) != 1 || got[0] != run {
				t.Errorf("RequestStop calls %v, want the payload's run %s", got, run)
			}
			if ok, err := h.Recheck(nil, core.StopRunAction("", session, run)); !ok || err != nil {
				t.Errorf("Recheck = %v, %v", ok, err)
			}
		})
	}

	t.Run("bad payload", func(t *testing.T) {
		agent := &porttest.Agent{}
		h, _ := NewStopRun(agent)
		a := core.StopRunAction(testProject, session, run)
		a.Payload = []byte(`{}`)
		if _, err := h.Execute(tenantCtx(t), a, core.Execution{Key: execKey}); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("Execute error %v, want ErrInvalid", err)
		}
		if len(agent.Calls()) != 0 {
			t.Errorf("agent called %v", agent.Calls())
		}
	})
}

func TestEndSessionHandler(t *testing.T) {
	const path = "/var/lib/deepflow/session"
	session := ids.New[ids.SessionID]()

	for name, tc := range map[string]struct {
		err    error
		status core.ActionStatus
		cause  string
		class  string
	}{
		"ended":           {nil, core.StatusDone, "", ""},
		"already ended":   {fmt.Errorf("%s: %w", path, port.ErrSessionEnded), core.StatusDone, "", ""},
		"running":         {fmt.Errorf("%s: %w", path, port.ErrSessionRunning), core.StatusFailed, CauseSessionRunning, "failed"},
		"unknown session": {fmt.Errorf("%s: %w", path, port.ErrUnknownSession), core.StatusFailed, "", "failed"},
		"other error":     {errors.New("open " + path), core.StatusFailed, "", "failed"},
		"canceled":        {fmt.Errorf("%s: %w", path, context.Canceled), core.StatusFailed, "", "canceled"},
	} {
		t.Run(name, func(t *testing.T) {
			agent := &porttest.Agent{EndFunc: func(context.Context, ids.SessionID) error { return tc.err }}
			h, err := NewEndSession(agent)
			if err != nil {
				t.Fatal(err)
			}
			if h.Kind() != core.ActionEndSession {
				t.Errorf("Kind %s", h.Kind())
			}
			a := core.EndSessionAction(testProject, session)
			o, err := h.Execute(tenantCtx(t), a, core.Execution{Key: execKey})
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if o.Status != tc.status || o.Cause != tc.cause || o.Uncounted {
				t.Errorf("outcome %+v, want status %s, cause %q, counted", o, tc.status, tc.cause)
			}
			if tc.class != "" && (strings.Contains(o.Detail, path) || !strings.HasSuffix(o.Detail, tc.class)) {
				t.Errorf("Detail %q, want one ending in %q without the path", o.Detail, tc.class)
			}
			got := calls[ids.SessionID](agent, "End")
			if len(got) != 1 || got[0] != session {
				t.Errorf("End calls %v, want the action's session %s", got, session)
			}
			if ok, err := h.Recheck(nil, a); !ok || err != nil {
				t.Errorf("Recheck = %v, %v", ok, err)
			}
		})
	}
}

func TestNewControlHandlersNeedAgent(t *testing.T) {
	if _, err := NewStopRun(nil); !errors.Is(err, ErrInvalid) {
		t.Errorf("NewStopRun(nil) error %v, want ErrInvalid", err)
	}
	if _, err := NewEndSession(nil); !errors.Is(err, ErrInvalid) {
		t.Errorf("NewEndSession(nil) error %v, want ErrInvalid", err)
	}
}
