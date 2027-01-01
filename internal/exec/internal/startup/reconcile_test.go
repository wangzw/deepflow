package startup

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

var now = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)

// fake stands in for both ports and records every call in order.
type fake struct {
	t       *testing.T
	records []Command
	readErr error
	// fail is the error of the call made for a command.
	fail map[ids.CommandID]error
	// after, when set, runs after each call.
	after func(call string)

	mu      sync.Mutex
	calls   []string
	endedAt map[ids.CommandID]time.Time
}

func newFake(t *testing.T, records ...Command) *fake {
	return &fake{t: t, records: records, fail: map[ids.CommandID]error{}, endedAt: map[ids.CommandID]time.Time{}}
}

func (f *fake) call(ctx context.Context, call string) {
	if _, ok := tenant.FromContext(ctx); !ok {
		f.t.Errorf("%s without a tenant", call)
	}
	f.mu.Lock()
	f.calls = append(f.calls, call)
	f.mu.Unlock()
	if f.after != nil {
		f.after(call)
	}
}

func (f *fake) Unfinished(ctx context.Context) ([]Command, error) {
	f.call(ctx, "unfinished")
	if f.readErr != nil {
		return nil, f.readErr
	}
	return slices.Clone(f.records), nil
}

func (f *fake) EndQueued(ctx context.Context, id ids.CommandID, at time.Time) error {
	f.mu.Lock()
	f.endedAt[id] = at
	f.mu.Unlock()
	f.call(ctx, "end "+string(id))
	return f.fail[id]
}

func (f *fake) TakeOver(ctx context.Context, id ids.CommandID) error {
	f.call(ctx, "take over "+string(id))
	return f.fail[id]
}

func (f *fake) Relaunch(ctx context.Context, id ids.CommandID) (exec.StartResult, error) {
	f.call(ctx, "relaunch "+string(id))
	if err := f.fail[id]; err != nil {
		return exec.StartResult{}, err
	}
	return exec.StartResult{ID: id, State: exec.CommandStarting, Unknown: true}, nil
}

func (f *fake) wantCalls(t *testing.T, want ...string) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if !slices.Equal(f.calls, want) {
		t.Fatalf("calls:\n got %q\nwant %q", f.calls, want)
	}
}

type logRecord struct {
	level slog.Level
	msg   string
	attrs map[string]string
	text  string
}

// logSink keeps every record written to it.
type logSink struct {
	mu      sync.Mutex
	records []logRecord
}

func (l *logSink) Enabled(context.Context, slog.Level) bool { return true }

func (l *logSink) Handle(_ context.Context, r slog.Record) error {
	rec := logRecord{level: r.Level, msg: r.Message, attrs: map[string]string{}}
	var text strings.Builder
	text.WriteString(r.Message)
	r.Attrs(func(a slog.Attr) bool {
		rec.attrs[a.Key] = a.Value.String()
		fmt.Fprintf(&text, " %s=%s", a.Key, a.Value)
		return true
	})
	rec.text = text.String()
	l.mu.Lock()
	defer l.mu.Unlock()
	l.records = append(l.records, rec)
	return nil
}

func (l *logSink) WithAttrs([]slog.Attr) slog.Handler { return l }
func (l *logSink) WithGroup(string) slog.Handler      { return l }

func (l *logSink) at(level slog.Level) []logRecord {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []logRecord
	for _, r := range l.records {
		if r.level == level {
			out = append(out, r)
		}
	}
	return out
}

// wantSummary checks the one info record and its counts.
func (l *logSink) wantSummary(t *testing.T, lost, takenOver, relaunched, failed int) {
	t.Helper()
	infos := l.at(slog.LevelInfo)
	if len(infos) != 1 {
		t.Fatalf("info records: got %d, want 1: %+v", len(infos), infos)
	}
	want := map[string]string{
		"tenant":     "tenant-a",
		"lost":       fmt.Sprint(lost),
		"taken_over": fmt.Sprint(takenOver),
		"relaunched": fmt.Sprint(relaunched),
		"failed":     fmt.Sprint(failed),
	}
	for k, v := range want {
		if got := infos[0].attrs[k]; got != v {
			t.Errorf("summary %s: got %q, want %q (%s)", k, got, v, infos[0].text)
		}
	}
}

func config(f *fake, sink *logSink) Config {
	return Config{Records: f, Commands: f, Now: func() time.Time { return now }, Logger: slog.New(sink)}
}

func enter(t *testing.T) context.Context {
	t.Helper()
	return tenanttest.Enter(t, context.Background(), "tenant-a")
}

func TestStartupReconcileTable(t *testing.T) {
	rows := []struct {
		name string
		rec  Command
		call string
		// lost, taken over, relaunched
		counts [3]int
	}{
		{
			"running",
			Command{ID: "cmd-running", State: exec.CommandRunning, BackendCommandID: "b-1"},
			"take over cmd-running",
			[3]int{0, 1, 0},
		},
		{
			"starting with a backend command id",
			Command{ID: "cmd-started", State: exec.CommandStarting, BackendCommandID: "b-2"},
			"take over cmd-started",
			[3]int{0, 1, 0},
		},
		{
			"starting without a backend command id",
			Command{ID: "cmd-resent", State: exec.CommandStarting},
			"relaunch cmd-resent",
			[3]int{0, 0, 1},
		},
		{
			"queued",
			Command{ID: "cmd-queued", State: exec.CommandQueued},
			"end cmd-queued",
			[3]int{1, 0, 0},
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			f, sink := newFake(t, row.rec), &logSink{}
			if err := Run(enter(t), config(f, sink)); err != nil {
				t.Fatalf("Run: %v", err)
			}
			f.wantCalls(t, "unfinished", row.call)
			if row.rec.State == exec.CommandQueued && !f.endedAt[row.rec.ID].Equal(now) {
				t.Errorf("ended at %v, want %v", f.endedAt[row.rec.ID], now)
			}
			if warns := sink.at(slog.LevelWarn); len(warns) != 0 {
				t.Errorf("warnings: %+v", warns)
			}
			sink.wantSummary(t, row.counts[0], row.counts[1], row.counts[2], 0)
		})
	}
}

func TestStartupCreationOrder(t *testing.T) {
	f, sink := newFake(t,
		Command{ID: "a1", State: exec.CommandRunning, BackendCommandID: "b-a1"},
		Command{ID: "b1", State: exec.CommandStarting},
		Command{ID: "a-queued", State: exec.CommandQueued},
		Command{ID: "a2", State: exec.CommandStarting},
		Command{ID: "b2", State: exec.CommandStarting, BackendCommandID: "b-b2"},
		Command{ID: "b-queued", State: exec.CommandQueued},
		Command{ID: "a3", State: exec.CommandStarting},
		Command{ID: "b3", State: exec.CommandRunning, BackendCommandID: "b-b3"},
	), &logSink{}
	if err := Run(enter(t), config(f, sink)); err != nil {
		t.Fatalf("Run: %v", err)
	}
	f.wantCalls(t, "unfinished",
		"end a-queued", "end b-queued",
		"take over a1", "relaunch b1", "relaunch a2", "take over b2", "relaunch a3", "take over b3")
	sink.wantSummary(t, 2, 3, 3, 0)
}

func TestStartupFailuresLoggedAndSkipped(t *testing.T) {
	t.Run("per record", func(t *testing.T) {
		f, sink := newFake(t,
			Command{ID: "q1", State: exec.CommandQueued},
			Command{ID: "r1", State: exec.CommandRunning, BackendCommandID: "b-r1"},
			Command{ID: "s1", State: exec.CommandStarting},
			Command{ID: "r2", State: exec.CommandRunning, BackendCommandID: "b-r2"},
			Command{ID: "s2", State: exec.CommandStarting},
			Command{ID: "q2", State: exec.CommandQueued},
			Command{ID: "f1", State: exec.CommandFinished},
		), &logSink{}
		f.fail["q1"] = errors.New("record moved on under /srv/deepflow/data")
		f.fail["r1"] = fmt.Errorf("sandbox module said /home/u/.secret: %w", exec.ErrNoSuchCommand)
		f.fail["s1"] = fmt.Errorf("sandbox module said /var/lib/speed: %w", exec.ErrBackendUnavailable)
		if err := Run(enter(t), config(f, sink)); err != nil {
			t.Fatalf("Run: %v", err)
		}
		f.wantCalls(t, "unfinished", "end q1", "end q2", "take over r1", "relaunch s1", "take over r2", "relaunch s2")

		warns := sink.at(slog.LevelWarn)
		want := map[string]string{
			"q1": "unclassified", "r1": "no such command", "s1": "backend unavailable", "f1": "unexpected state",
		}
		if len(warns) != len(want) {
			t.Fatalf("warnings: got %d, want %d: %+v", len(warns), len(want), warns)
		}
		for _, w := range warns {
			id := w.attrs["command"]
			class, ok := want[id]
			if !ok {
				t.Errorf("warning for %q: %s", id, w.text)
				continue
			}
			delete(want, id)
			if w.attrs["class"] != class || w.attrs["tenant"] != "tenant-a" {
				t.Errorf("warning for %s: %s, want class %q and tenant tenant-a", id, w.text, class)
			}
			for _, leak := range []string{"/srv", "/home", "/var/lib", "said", "moved on"} {
				if strings.Contains(w.text, leak) {
					t.Errorf("warning for %s holds %q: %s", id, leak, w.text)
				}
			}
		}
		sink.wantSummary(t, 1, 1, 1, 4)
	})

	t.Run("read failure is returned", func(t *testing.T) {
		f, sink := newFake(t, Command{ID: "r1", State: exec.CommandRunning, BackendCommandID: "b-r1"}), &logSink{}
		f.readErr = errors.New("database is locked")
		err := Run(enter(t), config(f, sink))
		if !errors.Is(err, f.readErr) {
			t.Fatalf("Run: got %v, want %v", err, f.readErr)
		}
		f.wantCalls(t, "unfinished")
	})

	t.Run("context ended", func(t *testing.T) {
		f, sink := newFake(t,
			Command{ID: "r1", State: exec.CommandRunning, BackendCommandID: "b-r1"},
			Command{ID: "r2", State: exec.CommandRunning, BackendCommandID: "b-r2"},
			Command{ID: "s1", State: exec.CommandStarting},
		), &logSink{}
		ctx, cancel := context.WithCancel(enter(t))
		defer cancel()
		f.after = func(call string) {
			if call == "take over r1" {
				cancel()
			}
		}
		err := Run(ctx, config(f, sink))
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run: got %v, want context.Canceled", err)
		}
		f.wantCalls(t, "unfinished", "take over r1")
	})
}

// TestStartupQueuedRecordMovedOn checks that a queued record that is no longer queued when Run ends it
// is left alone without a warning, and that the other records go on.
func TestStartupQueuedRecordMovedOn(t *testing.T) {
	f, sink := newFake(t,
		Command{ID: "q1", State: exec.CommandQueued},
		Command{ID: "r1", State: exec.CommandRunning, BackendCommandID: "b-r1"},
		Command{ID: "q2", State: exec.CommandQueued},
	), &logSink{}
	f.fail["q1"] = fmt.Errorf("records: command q1 is running: %w", ErrNotQueued)
	if err := Run(enter(t), config(f, sink)); err != nil {
		t.Fatalf("Run: %v", err)
	}
	f.wantCalls(t, "unfinished", "end q1", "end q2", "take over r1")
	if warns := sink.at(slog.LevelWarn); len(warns) != 0 {
		t.Errorf("warnings: %+v", warns)
	}
	sink.wantSummary(t, 1, 1, 0, 0)
	if got := sink.at(slog.LevelInfo)[0].attrs["moved_on"]; got != "1" {
		t.Errorf("summary moved_on: got %q, want \"1\"", got)
	}
}

func TestStartupNeedsTenant(t *testing.T) {
	f, sink := newFake(t, Command{ID: "q1", State: exec.CommandQueued}), &logSink{}
	err := Run(context.Background(), config(f, sink))
	if !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Fatalf("Run: got %v, want tenant.ErrNoTenantInContext", err)
	}
	f.wantCalls(t)
}
