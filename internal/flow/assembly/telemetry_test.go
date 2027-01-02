package assembly

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/telemetrytest"
)

func TestTelemetryCommandRecords(t *testing.T) {
	at := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	fake := telemetrytest.NewFake()
	runA, runB, runC, missing := ids.RunID("run-a"), ids.RunID("run-b"), ids.RunID("run-c"), ids.RunID("run-none")
	fake.SetCommands(telemetry.RunCommands{Run: runA, State: telemetry.StateFilled, Commands: []telemetry.Command{
		{ToolUseID: "t1", At: at, CommandText: telemetry.CommandText{Text: "make test", FullLength: 9}, Result: telemetry.ResultSuccess, Source: telemetry.SourceTelemetry},
		{ToolUseID: "t2", At: at.Add(time.Second), CommandText: telemetry.CommandText{Text: "git pu", FullLength: 400}, Result: telemetry.ResultFailure, Executor: "sub-1", Source: telemetry.SourceTranscript},
		{ToolUseID: "t3", At: at.Add(2 * time.Second), CommandText: telemetry.CommandText{Text: "ls", FullLength: 2}, Result: telemetry.ResultUnknown, Source: telemetry.SourceTelemetry},
	}})
	fake.SetCommands(telemetry.RunCommands{Run: runB, State: telemetry.StateIncomplete})
	fake.SetCommands(telemetry.RunCommands{Run: runC, State: telemetry.StatePending})

	got, err := NewTelemetry(fake).CommandRecords(context.Background(), []ids.RunID{runB, missing, runA, runC})
	if err != nil {
		t.Fatalf("CommandRecords: %v", err)
	}
	want := map[ids.RunID]port.RunCommands{
		runA: {Run: runA, State: port.CompletionFilled, Commands: []port.Command{
			{ToolUseID: "t1", At: at, Text: "make test", FullLength: 9, Result: port.CommandSuccess, Source: port.CommandSourceTelemetry},
			{ToolUseID: "t2", At: at.Add(time.Second), Text: "git pu", FullLength: 400, Result: port.CommandFailure, Executor: "sub-1", Source: port.CommandSourceTranscript},
			{ToolUseID: "t3", At: at.Add(2 * time.Second), Text: "ls", FullLength: 2, Result: port.CommandUnknown, Source: port.CommandSourceTelemetry},
		}},
		runB: {Run: runB, State: port.CompletionIncomplete},
		runC: {Run: runC, State: port.CompletionPending},
	}
	if len(got[runB].Commands) != 0 {
		t.Errorf("run without commands has %d commands", len(got[runB].Commands))
	}
	for _, r := range []ids.RunID{runA, runB, runC} {
		g, w := got[r], want[r]
		if len(g.Commands) == 0 && len(w.Commands) == 0 {
			g.Commands, w.Commands = nil, nil
		}
		if !reflect.DeepEqual(g, w) {
			t.Errorf("run %s = %+v, want %+v", r, g, w)
		}
	}
	if _, ok := got[missing]; ok || len(got) != 3 {
		t.Errorf("a run not found must be absent; got %d entries, missing present=%v", len(got), ok)
	}
	calls := fake.Calls()
	if len(calls) != 1 || !reflect.DeepEqual(calls[0].Runs, []ids.RunID{runB, missing, runA, runC}) {
		t.Errorf("telemetry calls = %+v, want one call with the runs in the order given", calls)
	}
}

func TestTelemetryCommandRecordsStatesTotal(t *testing.T) {
	for _, s := range port.CompletionPending.Values() {
		fake := telemetrytest.NewFake()
		fake.SetCommands(telemetry.RunCommands{Run: "r", State: telemetry.CompletionState(s)})
		got, err := NewTelemetry(fake).CommandRecords(context.Background(), []ids.RunID{"r"})
		if err != nil || got["r"].State != s {
			t.Errorf("state %q: got %q, err %v", s, got["r"].State, err)
		}
	}
}

func TestTelemetryCommandRecordsError(t *testing.T) {
	secret := errors.New("disk /srv/secret-path failed")
	fake := telemetrytest.NewFake()
	fake.FailNext(secret)
	got, err := NewTelemetry(fake).CommandRecords(context.Background(), []ids.RunID{"r"})
	if err == nil {
		t.Fatalf("no error, got %v", got)
	}
	if !errors.Is(err, secret) {
		t.Errorf("errors.Is to the telemetry error lost: %v", err)
	}
	if strings.Contains(err.Error(), "secret-path") {
		t.Errorf("error text carries the lower module's text: %q", err)
	}
	if got != nil {
		t.Errorf("result %v with an error", got)
	}

	bad := telemetrytest.NewFake()
	bad.SetCommands(telemetry.RunCommands{Run: "r", State: "bogus"})
	if _, err := NewTelemetry(bad).CommandRecords(context.Background(), []ids.RunID{"r"}); err == nil || !strings.Contains(err.Error(), "bogus") {
		t.Errorf("an unknown state must fail naming it, got %v", err)
	}
}
