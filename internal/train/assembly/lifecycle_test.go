package assembly

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/log"

	"github.com/wangzw/deepflow/internal/train/internal/executor"
)

const startupRecord = "startup: processing lines and action records started"

type fakeLines struct {
	executor.Line
	calls       *[]string
	start, stop error
}

func (f *fakeLines) Start(context.Context) error {
	*f.calls = append(*f.calls, "lines.Start")
	return f.start
}

func (f *fakeLines) Stop(context.Context) error {
	*f.calls = append(*f.calls, "lines.Stop")
	return f.stop
}

type fakeActions struct {
	calls       *[]string
	line        executor.Line
	start, stop error
}

func (f *fakeActions) Start(_ context.Context, l executor.Line) error {
	*f.calls = append(*f.calls, "actions.Start")
	f.line = l
	return f.start
}

func (f *fakeActions) Stop(context.Context) error {
	*f.calls = append(*f.calls, "actions.Stop")
	return f.stop
}

// TestInstanceStartAndStopOrder checks that Start starts the processing lines before the execution of the action
// records, which it hands the lines, and that Stop stops the execution before the lines.
func TestInstanceStartAndStopOrder(t *testing.T) {
	var calls []string
	lines, actions := &fakeLines{calls: &calls}, &fakeActions{calls: &calls}
	i := &Instance{lines: lines, actions: actions}
	var logs bytes.Buffer
	lctx := log.WithLogger(ctx, slog.New(slog.NewJSONHandler(&logs, nil)))
	if err := i.Start(lctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if want := []string{"lines.Start", "actions.Start"}; !slices.Equal(calls, want) {
		t.Errorf("Start called %v, want %v", calls, want)
	}
	if actions.line != executor.Line(lines) {
		t.Errorf("the execution of the action records got the line %v, want the processing lines", actions.line)
	}
	if !strings.Contains(logs.String(), startupRecord) {
		t.Errorf("log %q has no startup record", logs.String())
	}
	calls = nil
	if err := i.Stop(lctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if want := []string{"actions.Stop", "lines.Stop"}; !slices.Equal(calls, want) {
		t.Errorf("Stop called %v, want %v", calls, want)
	}
}

// TestInstanceStartFailureStopsWhatStarted checks that when the start of either part fails, Start stops the parts
// it started, the execution of the action records before the lines, returns the errors of the start and of the
// stops, and writes no startup record.
func TestInstanceStartFailureStopsWhatStarted(t *testing.T) {
	startErr, stopErr := errors.New("start failed"), errors.New("stop failed")
	for _, tc := range []struct {
		name                    string
		linesStart, actionStart error
		want                    []string
	}{
		{"processing lines", startErr, nil, []string{"lines.Start", "lines.Stop"}},
		{"action records", nil, startErr, []string{"lines.Start", "actions.Start", "actions.Stop", "lines.Stop"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls []string
			i := &Instance{
				lines:   &fakeLines{calls: &calls, start: tc.linesStart, stop: stopErr},
				actions: &fakeActions{calls: &calls, start: tc.actionStart},
			}
			var logs bytes.Buffer
			err := i.Start(log.WithLogger(ctx, slog.New(slog.NewJSONHandler(&logs, nil))))
			if !errors.Is(err, startErr) || !errors.Is(err, stopErr) {
				t.Errorf("Start = %v, want the errors of the start and of the stop", err)
			}
			if !slices.Equal(calls, tc.want) {
				t.Errorf("Start called %v, want %v", calls, tc.want)
			}
			if strings.Contains(logs.String(), startupRecord) {
				t.Errorf("a failed start wrote the startup record: %q", logs.String())
			}
		})
	}
}
