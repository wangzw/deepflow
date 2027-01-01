package sessions

import (
	"errors"
	"slices"
	"testing"

	"github.com/vislake/speed/pkg/clock/clocktest"

	"github.com/wangzw/deepflow/internal/flow/core"
)

func TestHandlersList(t *testing.T) {
	want := []core.ActionKind{
		core.ActionStartEngineer, core.ActionStartReview, core.ActionStartArchitect,
		core.ActionStartDispatcher, core.ActionStartTriage, core.ActionStopRun, core.ActionEndSession,
	}
	cfg := Config{
		Agent: newAgent(), Clock: clocktest.New(t0), RetryMin: retryMin, RetryMax: retryMax,
		Recheck: func(*core.Snapshot, core.Action) (bool, error) { return true, nil },
	}

	t.Run("seven kinds once each", func(t *testing.T) {
		list, err := Handlers(cfg)
		if err != nil {
			t.Fatal(err)
		}
		var kinds []core.ActionKind
		var hs core.Handlers
		for _, h := range list {
			kinds = append(kinds, h.Kind())
			if err := hs.Add(h); err != nil {
				t.Errorf("Add(%s): %v", h.Kind(), err)
			}
		}
		slices.Sort(kinds)
		if !slices.Equal(kinds, slices.Sorted(slices.Values(want))) {
			t.Errorf("kinds %v, want %v", kinds, want)
		}
		for _, k := range want {
			if slices.Contains(hs.Missing(), k) {
				t.Errorf("%s still missing", k)
			}
		}
	})

	t.Run("config error", func(t *testing.T) {
		bad := cfg
		bad.Agent = nil
		list, err := Handlers(bad)
		if !errors.Is(err, ErrInvalid) || list != nil {
			t.Errorf("Handlers = %v, %v, want nil and ErrInvalid", list, err)
		}
	})
}
