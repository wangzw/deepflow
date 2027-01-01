package store

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// TestRunStateAndOpenRuns checks what the runner reads of one run, and that
// OpenRuns lists the runs without an outcome of the context's tenant only.
func TestRunStateAndOpenRuns(t *testing.T) {
	f := newFixture(t)
	project, item := ids.New[ids.ProjectID](), ids.New[ids.ItemID]()
	s := newSession(agent.KindEngineer, project, item, t0)
	s.BriefVersion = "brief-3"
	s.Launch = &port.LaunchConfig{Image: "img", WorkDir: "/w", Env: map[string]string{"K": "v"}, Mounts: []port.Mount{{Host: "/h", Sandbox: "/s"}}}
	f.put(t, f.ctxA, s)

	first := newRun(s.ID, t0)
	first.end(t0.Add(time.Minute))
	open := newRun(s.ID, t0.Add(time.Hour))
	open.Message = "please do"
	open.CommandLine = []string{"claude", "-p"}
	open.FreshTranscript = true
	open.CommandID = "cmd"
	f.put(t, f.ctxA, first, open)
	f.put(t, f.ctxA,
		&InputMessageRow{RunID: open.ID, ID: "m2", Seq: 2, Purpose: agent.PurposeUser, Text: "later", WrittenAt: ptr(t0.Add(3 * time.Hour))},
		&InputMessageRow{RunID: open.ID, ID: "m1", Seq: 1, Purpose: agent.PurposeFirstInput, Text: "first", WrittenAt: ptr(t0.Add(time.Hour)), ConfirmedAt: ptr(t0.Add(2 * time.Hour))},
	)
	other := newSession(agent.KindDispatcher, project, "", t0)
	otherOpen := newRun(other.ID, t0)
	f.put(t, f.ctxB, other, otherOpen)

	st, err := f.store.RunState(f.ctxA, open.ID)
	if err != nil {
		t.Fatal(err)
	}
	if st.Run.ID != open.ID || st.Run.Session != s.ID || st.Session.ID != s.ID || !slices.Equal(st.Session.Runs, []ids.RunID{first.ID, open.ID}) {
		t.Errorf("run and session = %+v, %+v", st.Run, st.Session)
	}
	if st.Launch.Image != "img" || st.Launch.Env["K"] != "v" || len(st.Launch.Mounts) != 1 || st.BriefVersion != "brief-3" {
		t.Errorf("launch %+v, brief %q", st.Launch, st.BriefVersion)
	}
	if st.Message != "please do" || !slices.Equal(st.CommandLine, []string{"claude", "-p"}) || !st.FreshTranscript {
		t.Errorf("message %q, command line %q, fresh %v", st.Message, st.CommandLine, st.FreshTranscript)
	}
	if len(st.Messages) != 2 || st.Messages[0].ID != "m1" || st.Messages[1].ID != "m2" ||
		!st.Messages[0].WrittenAt.Equal(t0.Add(time.Hour)) || !st.Messages[0].ConfirmedAt.Equal(t0.Add(2*time.Hour)) ||
		!st.Messages[1].ConfirmedAt.IsZero() || st.Messages[0].Text != "first" || st.Messages[1].Purpose != agent.PurposeUser {
		t.Errorf("messages = %+v", st.Messages)
	}
	ended, err := f.store.RunState(f.ctxA, first.ID)
	if err != nil || ended.Run.Outcome == nil || ended.Launch.Image != "img" {
		t.Errorf("RunState of an ended run: %+v, %v", ended, err)
	}
	if _, err = f.store.RunState(f.ctxB, open.ID); !errors.Is(err, agent.ErrUnknownRun) {
		t.Errorf("RunState of the other tenant's run: err = %v, want ErrUnknownRun", err)
	}

	a, err := f.store.OpenRuns(f.ctxA)
	if err != nil || len(a) != 1 || a[0].Run.ID != open.ID {
		t.Errorf("OpenRuns of tenant A = %d runs, %v", len(a), err)
	}
	b, err := f.store.OpenRuns(f.ctxB)
	if err != nil || len(b) != 1 || b[0].Run.ID != otherOpen.ID {
		t.Errorf("OpenRuns of tenant B = %d runs, %v", len(b), err)
	}
}
