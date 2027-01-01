package assembly_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/internal/store"
)

// resolveAs resolves the capability T from reg.
func resolveAs[T any](reg *core.Registry) (any, error) {
	v, err := core.Resolve[T](reg)
	return v, err
}

// TestEveryCapabilityIsOneInstance checks that the six interfaces and the
// query kinds resolve to one instance, which gives external's query kinds.
func TestEveryCapabilityIsOneInstance(t *testing.T) {
	r := newRig(t)
	err := r.drive(core.StageNew, func(_ context.Context, reg *core.Registry) error {
		source, err := core.Resolve[querykind.Source](reg)
		if err != nil {
			return err
		}
		for name, resolve := range map[string]func(*core.Registry) (any, error){
			"Projects":     resolveAs[external.Projects],
			"Observations": resolveAs[external.Observations],
			"Issues":       resolveAs[external.Issues],
			"Checks":       resolveAs[external.Checks],
			"Branches":     resolveAs[external.Branches],
			"Materials":    resolveAs[external.Materials],
		} {
			v, err := resolve(reg)
			if err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
			if v != any(source) {
				return fmt.Errorf("%s resolves to another instance than querykind.Source", name)
			}
		}
		if got, want := kindNames(source.Kinds()), kindNames(store.Kinds()); len(want) != len(externalTables) || !slices.Equal(got, want) {
			return fmt.Errorf("kinds = %v, want %v", got, want)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("drive: %v", err)
	}
}

// TestStartLoadsBeforeRecording checks that Start loads the stored token
// states before the first record run: a stored invalid token with no project
// to observe is still invalid after that run, which would write the gate's
// initial valid state over it had it come first.
func TestStartLoadsBeforeRecording(t *testing.T) {
	r := newRig(t, active(tenantAlpha))
	alpha := enter(t, tenantAlpha)
	if _, err := r.store.SetTokenState(alpha, githubURL, true, external.TokenRejected, confirmedAt); err != nil {
		t.Fatalf("store the token invalid: %v", err)
	}
	err := r.drive(core.StageStart, func(context.Context, *core.Registry) error {
		if err := r.nextRun().err; err != nil {
			return fmt.Errorf("first record run: %w", err)
		}
		invalid, failure, err := r.store.TokenState(alpha, githubURL)
		if err != nil {
			return fmt.Errorf("read the token state: %w", err)
		}
		if !invalid || failure != external.TokenRejected {
			return fmt.Errorf("token state after the first record run = %v, %q; want invalid, %q",
				invalid, failure, external.TokenRejected)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("drive: %v", err)
	}
}

// TestTokenStateRecordedForLaterTenants checks that a tenant that joins the
// roster after Start gets a token state once the clock passes one minute.
func TestTokenStateRecordedForLaterTenants(t *testing.T) {
	r := newRig(t, active(tenantAlpha))
	err := r.drive(core.StageStart, func(context.Context, *core.Registry) error {
		if err := r.nextRun().err; err != nil {
			return fmt.Errorf("first record run: %w", err)
		}
		r.roster.set([]tenant.Tenant{active(tenantAlpha), active(tenantBeta)}, nil)
		r.clock.Advance(time.Minute)
		if err := r.nextRun().err; err != nil {
			return fmt.Errorf("record run a minute later: %w", err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("drive: %v", err)
	}
	var rows []store.TokenStateRow
	if err := r.db.DB().WithContext(enter(t, tenantBeta)).Find(&rows).Error; err != nil {
		t.Fatalf("read the token states of %s: %v", tenantBeta, err)
	}
	if len(rows) != 1 || rows[0].ForgeURL != githubURL || rows[0].Invalid {
		t.Errorf("token states of %s = %+v, want %s valid", tenantBeta, rows, githubURL)
	}
}

// TestRecordFailureLogsNoRawText checks that a failed record run reaches the
// loop's log record as a fixed text without the failure's own text.
func TestRecordFailureLogsNoRawText(t *testing.T) {
	const marker = "/srv/secret/roster-marker"
	r := newRig(t, active(tenantAlpha))
	err := r.drive(core.StageStart, func(context.Context, *core.Registry) error {
		if err := r.nextRun().err; err != nil {
			return fmt.Errorf("first record run: %w", err)
		}
		r.roster.set(nil, errors.New("roster unavailable at "+marker))
		r.clock.Advance(time.Minute)
		switch err := r.nextRun().err; {
		case errors.Is(err, errNoRun):
			return err
		case err == nil:
			return errors.New("the record run with the roster failing succeeded, want its failure")
		}
		rec, err := r.logs.waitFor("of the failed record run", func(rec logRecord) bool {
			return rec.message == "loop: a run failed" && rec.attrs["loop"] == "external token-state record"
		})
		if err != nil {
			return err
		}
		if !strings.HasPrefix(rec.attrs["error"], "external token-state record failed") {
			return fmt.Errorf("the loop's record has error %q, want the record's fixed text", rec.attrs["error"])
		}
		if r.logs.mentions(marker) {
			return errors.New("a log record carries the roster's error text")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("drive: %v", err)
	}
}

// TestStartLogsThroughModuleLogger checks that Start writes its record through
// the logger named after the module, with the forges and the number of
// tenants cleaned.
func TestStartLogsThroughModuleLogger(t *testing.T) {
	r := newRig(t, active(tenantAlpha), active(tenantBeta))
	err := r.drive(core.StageStart, func(context.Context, *core.Registry) error {
		rec, ok := r.logs.find(func(rec logRecord) bool { return rec.message == "external started" })
		if !ok {
			return errors.New("no start record among the module's log records")
		}
		for k, v := range map[string]string{
			log.ModuleAttrKey: external.ModuleName, "forges": "[" + githubURL + "]", "tenants_cleaned": "2",
		} {
			if rec.attrs[k] != v {
				return fmt.Errorf("start record %s = %q, want %q", k, rec.attrs[k], v)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("drive: %v", err)
	}
}

// TestStopStopsBackgroundWork checks that Stop returns nil, ends the record
// loop, whose runs' context it cancels, and leaves no timer armed, so no
// record run happens when the clock advances.
func TestStopStopsBackgroundWork(t *testing.T) {
	r := newRig(t, active(tenantAlpha))
	var first recordRun
	err := r.drive(core.StageStart, func(context.Context, *core.Registry) error {
		first = r.nextRun()
		return first.err
	})
	if err != nil {
		t.Fatalf("drive to the first record run and stop: %v", err)
	}
	if first.ctx.Err() == nil {
		t.Error("the record loop's context is live after Stop")
	}
	r.clock.Advance(time.Hour)
	if n := r.clock.Waiters(); n != 0 {
		t.Errorf("%d timers armed after Stop, want none", n)
	}
	select {
	case <-r.runs:
		t.Error("a token-state record run after Stop")
	default:
	}
}
