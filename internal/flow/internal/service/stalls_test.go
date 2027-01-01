package service_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/inputs"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

type stallCase struct {
	sit   flow.Situation
	clear bool
	kind  core.InputKind
}

func stallCases() []stallCase {
	return []stallCase{
		{flow.SituationNoOutput, false, core.InputSituationNoOutput},
		{flow.SituationNoOutput, true, core.InputSituationNoOutputPassed},
		{flow.SituationNotStopping, false, core.InputSituationNotStopping},
		{flow.SituationNotStopping, true, core.InputSituationNotStoppingPassed},
		{flow.SituationAssistantInvalid, false, core.InputSituationAssistantInvalid},
		{flow.SituationAssistantInvalid, true, core.InputSituationAssistantInvalidPassed},
	}
}

func stall(r rig, svc flow.StalledRuns, run ids.RunID, c stallCase) error {
	if c.clear {
		return svc.ClearStall(r.ctx, run, c.sit)
	}
	return svc.ProposeStall(r.ctx, run, c.sit)
}

func stallInputs(r rig, run ids.RunID, kind core.InputKind) []store.Input {
	var got []store.Input
	for _, in := range r.inputs() {
		if in.Identity == string(run) && in.Kind == string(kind) {
			got = append(got, in)
		}
	}
	return got
}

func TestStallInputs(t *testing.T) {
	for _, run := range []struct {
		name    string
		id      ids.RunID
		session ids.SessionID
		project ids.ProjectID
	}{
		{"owner's project line", runEng, sessionEng, registered},
		{"service-level line", runAss, sessionAss, ""},
	} {
		t.Run(run.name, func(t *testing.T) {
			r := open(t)
			world(r)
			wakes := 0
			for _, c := range stallCases() {
				if err := stall(r, r.svc, run.id, c); err != nil {
					t.Fatalf("%s clear=%v: %v", c.sit, c.clear, err)
				}
				wakes++
				got := stallInputs(r, run.id, c.kind)
				if len(got) != 1 || got[0].Project != run.project || !got[0].At.Equal(at(0)) {
					t.Fatalf("%s: inputs %+v; want one on the line of %q at at(0)", c.kind, got, run.project)
				}
				in, err := inputs.Decode(got[0])
				if err != nil {
					t.Fatalf("%s: %v", c.kind, err)
				}
				if p, ok := in.Payload.(core.SituationInput); !ok || p.Run != run.id || p.Session != run.session {
					t.Errorf("%s: payload %+v; want run %s session %s", c.kind, in.Payload, run.id, run.session)
				}
				if w := r.wakes.got(); len(w) != wakes || w[wakes-1] != run.project {
					t.Errorf("%s: lines woken %q; want %q last", c.kind, w, run.project)
				}
			}
			before := len(r.inputs())
			for _, c := range stallCases() {
				if err := stall(r, r.svc, run.id, c); err != nil {
					t.Fatalf("repeat %s clear=%v: %v", c.sit, c.clear, err)
				}
			}
			if n := len(r.inputs()); n != before || len(r.wakes.got()) != wakes {
				t.Errorf("repeats left %d inputs and %d wakes; want %d and %d", n, len(r.wakes.got()), before, wakes)
			}
		})
	}
}

func TestStallRefusals(t *testing.T) {
	r := open(t)
	world(r)
	for _, c := range []struct {
		name string
		run  ids.RunID
		sit  flow.Situation
		text string
	}{
		{"empty run", "", flow.SituationNoOutput, "run"},
		{"malformed run", "not-a-run", flow.SituationNoOutput, "run"},
		{"unknown situation", runEng, "other", "situation"},
		{"empty situation", runEng, "", "situation"},
		{"unknown run", unknown, flow.SituationNoOutput, unknown},
	} {
		t.Run(c.name, func(t *testing.T) {
			for _, clear := range []bool{false, true} {
				var err error
				if clear {
					err = r.svc.ClearStall(r.ctx, c.run, c.sit)
				} else {
					err = r.svc.ProposeStall(r.ctx, c.run, c.sit)
				}
				if !errors.Is(err, flow.ErrInvalidRequest) || !strings.Contains(err.Error(), c.text) {
					t.Errorf("clear=%v: %v; want ErrInvalidRequest naming %q", clear, err, c.text)
				}
			}
		})
	}
	if n := len(r.inputs()); n != 0 || len(r.wakes.got()) != 0 {
		t.Errorf("refusals left %d inputs and %d wakes", n, len(r.wakes.got()))
	}
}

func TestStallStoreFailure(t *testing.T) {
	for _, method := range []string{"Transact", "AddInput"} {
		t.Run(method, func(t *testing.T) {
			f, svc := openFailing(t)
			injected := errors.New("injected failure text")
			f.store.Fail(method, injected, 1)
			err := svc.ProposeStall(f.r.ctx, runEng, flow.SituationNoOutput)
			if !errors.Is(err, injected) || strings.Contains(err.Error(), injected.Error()) {
				t.Fatalf("ProposeStall = %v; want an error wrapping the failure without its text", err)
			}
			if n := len(f.r.inputs()); n != 0 || len(f.r.wakes.got()) != 0 {
				t.Fatalf("a failed call left %d inputs and %d wakes", n, len(f.r.wakes.got()))
			}
			if err := svc.ProposeStall(f.r.ctx, runEng, flow.SituationNoOutput); err != nil {
				t.Fatalf("retry: %v", err)
			}
			if got := stallInputs(f.r, runEng, core.InputSituationNoOutput); len(got) != 1 {
				t.Errorf("retry stored %d inputs, want 1", len(got))
			}
		})
	}
	t.Run("agent", func(t *testing.T) {
		f, svc := openFailing(t)
		injected := errors.New("injected agent text")
		f.r.agent.RunFunc = func(context.Context, *gorm.DB, ids.RunID) (port.RunInfo, error) {
			return port.RunInfo{}, injected
		}
		err := svc.ClearStall(f.r.ctx, runEng, flow.SituationNoOutput)
		if !errors.Is(err, injected) || errors.Is(err, flow.ErrInvalidRequest) || strings.Contains(err.Error(), injected.Error()) {
			t.Fatalf("ClearStall = %v; want an error wrapping the failure, not invalid, without its text", err)
		}
		if n := len(f.r.inputs()); n != 0 {
			t.Errorf("a failed call left %d inputs", n)
		}
	})
}
