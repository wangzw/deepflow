package assembly

import (
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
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

// TestTelemetryEnumsFromTelemetry checks that every completion state, command
// result and command source the telemetry package declares has a port value
// of the same text that converts back to it, so a value telemetry adds fails
// here until the adapter maps it.
func TestTelemetryEnumsFromTelemetry(t *testing.T) {
	declared := telemetryConstants(t)
	fromTelemetry(t, completionTable, declared["CompletionState"])
	fromTelemetry(t, commandResultTable, declared["Result"])
	fromTelemetry(t, commandSourceTable, declared["Source"])
}

// fromTelemetry reports each of telemetry's values that table does not map to
// a port value of the same text and back.
func fromTelemetry[P portEnum, L ~string](t *testing.T, table enumTable[P, L], values []string) {
	t.Helper()
	if len(values) == 0 {
		t.Errorf("telemetry declares no %s values", table.name)
	}
	for _, v := range values {
		p, err := table.portOf(L(v))
		if err != nil {
			t.Errorf("portOf(%q): %v", v, err)
			continue
		}
		if back, err := table.ledgerOf(p); string(p) != v || err != nil || string(back) != v {
			t.Errorf("%s %q: port value %q, back %q, %v", table.name, v, p, back, err)
		}
	}
}

// telemetryConstants returns, by type name, the texts of the string constants
// that the telemetry package's non-test files declare with an explicit type.
func telemetryConstants(t *testing.T) map[string][]string {
	t.Helper()
	dir := filepath.Join("..", "..", "telemetry")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string][]string{}
	fset := token.NewFileSet()
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range f.Decls {
			g, ok := d.(*ast.GenDecl)
			if !ok || g.Tok != token.CONST {
				continue
			}
			for _, s := range g.Specs {
				v, ok := s.(*ast.ValueSpec)
				if !ok {
					continue
				}
				typ, ok := v.Type.(*ast.Ident)
				if !ok {
					continue
				}
				for _, val := range v.Values {
					lit, ok := val.(*ast.BasicLit)
					if !ok || lit.Kind != token.STRING {
						continue
					}
					text, err := strconv.Unquote(lit.Value)
					if err != nil {
						t.Fatal(err)
					}
					out[typ.Name] = append(out[typ.Name], text)
				}
			}
		}
	}
	return out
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
