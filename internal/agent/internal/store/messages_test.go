package store

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// storedUTC reports whether a time read back from a column is set and has no
// offset from UTC.
func storedUTC(t *time.Time) bool {
	if t == nil {
		return false
	}
	_, offset := t.Zone()
	return offset == 0
}

// TestMessageRegisteredOnce checks that messages are registered once in
// registration order, that a repeat returns the current state unchanged, that
// the first write time is kept, and the refused inputs.
func TestMessageRegisteredOnce(t *testing.T) {
	f := newWriteFixture(t)
	in := startInput(newKey(), agent.KindEngineer, engineerOwner())
	f.begin(t, f.ctxA, in)

	hello := port.Message{ID: "m-hello", Purpose: agent.PurposeUser, Text: "hello"}
	got, repeat, err := f.store.RecordMessage(f.ctxA, in.Run, hello)
	if err != nil || repeat || got.Message != hello || !got.WrittenAt.IsZero() || !got.ConfirmedAt.IsZero() {
		t.Fatalf("RecordMessage = %+v, %v, %v; want the message unwritten, false", got, repeat, err)
	}
	stop := port.Message{ID: "m-stop", Purpose: agent.PurposeStop, Text: "stop now"}
	if _, repeat, err = f.store.RecordMessage(f.ctxA, in.Run, stop); err != nil || repeat {
		t.Fatalf("RecordMessage(stop) = %v, %v", repeat, err)
	}

	east := time.FixedZone("east", 3600)
	written := t0.Add(time.Minute).In(east)
	for _, at := range []time.Time{written, written.Add(time.Minute)} {
		if err = f.store.RecordMessageWritten(f.ctxA, in.Run, hello.ID, at); err != nil {
			t.Fatalf("RecordMessageWritten(%v): %v", at, err)
		}
	}
	changed := port.Message{ID: hello.ID, Purpose: agent.PurposeStop, Text: "other"}
	got, repeat, err = f.store.RecordMessage(f.ctxA, in.Run, changed)
	if err != nil || !repeat || got.Message != hello || !got.WrittenAt.Equal(written) || !got.ConfirmedAt.IsZero() {
		t.Errorf("repeat = %+v, %v, %v; want the stored message written at %v, true", got, repeat, err, written)
	}

	state, err := f.store.RunState(f.ctxA, in.Run)
	if err != nil {
		t.Fatal(err)
	}
	var order []agent.MessageID
	for _, m := range state.Messages {
		order = append(order, m.ID)
	}
	if want := []agent.MessageID{in.FirstInput, hello.ID, stop.ID}; !slices.Equal(order, want) {
		t.Errorf("RunState.Messages %v, want %v", order, want)
	}
	var rows []InputMessageRow
	if err = f.handle.WithContext(f.ctxA).Where("run_id = ?", string(in.Run)).Order("seq").Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	for i, r := range rows {
		if r.Seq != int64(i+1) || r.ID != order[i] {
			t.Errorf("row %d: seq %d id %s, want %d %s", i, r.Seq, r.ID, i+1, order[i])
		}
	}
	if len(rows) != 3 || !storedUTC(rows[1].WrittenAt) {
		t.Errorf("stored rows %+v, want three with the write time in UTC", rows)
	}

	other := startInput(newKey(), agent.KindEngineer, engineerOwner())
	other.FirstInput = ""
	f.begin(t, f.ctxB, other)
	if _, repeat, err = f.store.RecordMessage(f.ctxB, other.Run, hello); err != nil || repeat {
		t.Errorf("the same identifier on another run = %v, %v; want false, nil", repeat, err)
	}
	if n := f.count(t, f.ctxB, &InputMessageRow{}, "run_id = ? AND seq = 1", string(other.Run)); n != 1 {
		t.Errorf("another run's first registration: %d rows with seq 1, want 1", n)
	}

	if _, _, err = f.store.RecordMessage(f.ctxA, in.Run, port.Message{ID: "m-bad", Purpose: "shout"}); !errors.Is(err, agent.ErrInvalidRequest) {
		t.Errorf("invalid purpose: err = %v, want ErrInvalidRequest", err)
	}
	for _, c := range []struct {
		name string
		run  ids.RunID
	}{{"unknown run", ids.New[ids.RunID]()}, {"other tenant's run", other.Run}} {
		if _, _, err = f.store.RecordMessage(f.ctxA, c.run, hello); !errors.Is(err, agent.ErrUnknownRun) {
			t.Errorf("RecordMessage on %s: err = %v, want ErrUnknownRun", c.name, err)
		}
		if err = f.store.RecordMessageWritten(f.ctxA, c.run, hello.ID, written); !errors.Is(err, agent.ErrUnknownRun) {
			t.Errorf("RecordMessageWritten on %s: err = %v, want ErrUnknownRun", c.name, err)
		}
	}
	err = f.store.RecordMessageWritten(f.ctxA, in.Run, "m-missing", written)
	if !errors.Is(err, agent.ErrInvalidRequest) || !strings.Contains(err.Error(), "m-missing") {
		t.Errorf("unknown message: err = %v, want ErrInvalidRequest naming m-missing", err)
	}
}

// TestMessageConfirmedChange checks that a confirmation is recorded once and
// appends message_confirmed only for a first input or user message of an
// assistant session.
func TestMessageConfirmedChange(t *testing.T) {
	f := newWriteFixture(t)
	in := startInput(newKey(), agent.KindAssistant, agent.Owner{Conversation: ids.New[ids.ConversationID]()})
	f.begin(t, f.ctxA, in)
	user := port.Message{ID: "m-user", Purpose: agent.PurposeUser, Text: "hi"}
	stop := port.Message{ID: "m-stop", Purpose: agent.PurposeStop, Text: "stop"}
	for _, m := range []port.Message{user, stop} {
		if _, _, err := f.store.RecordMessage(f.ctxA, in.Run, m); err != nil {
			t.Fatal(err)
		}
	}

	at := t0.Add(time.Hour).In(time.FixedZone("west", -7200))
	for i, msg := range []agent.MessageID{in.FirstInput, in.FirstInput, user.ID, stop.ID} {
		if err := f.store.RecordMessageConfirmed(f.ctxA, in.Run, msg, at.Add(time.Duration(i)*time.Minute)); err != nil {
			t.Fatalf("RecordMessageConfirmed(%s): %v", msg, err)
		}
	}
	got := f.streamChanges(t, f.ctxA, agent.AssistantStream)
	want := []agent.RunChange{
		{
			Stream: agent.AssistantStream, Seq: 1, Kind: agent.ChangeMessageConfirmed, At: at, Run: in.Run,
			Session: in.Session, Message: in.FirstInput, Purpose: agent.PurposeFirstInput,
		},
		{
			Stream: agent.AssistantStream, Seq: 2, Kind: agent.ChangeMessageConfirmed, At: at.Add(2 * time.Minute),
			Run: in.Run, Session: in.Session, Message: user.ID, Purpose: agent.PurposeUser,
		},
	}
	if len(got) != len(want) {
		t.Fatalf("assistant stream %+v, want %+v", got, want)
	}
	for i := range want {
		g, w := got[i], want[i]
		if !g.At.Equal(w.At) {
			t.Errorf("change %d at %v, want %v", i, g.At, w.At)
		}
		g.At = w.At
		if g != w {
			t.Errorf("change %d = %+v, want %+v", i, g, w)
		}
	}
	state, err := f.store.RunState(f.ctxA, in.Run)
	if err != nil {
		t.Fatal(err)
	}
	wantConfirmed := []time.Time{at, at.Add(2 * time.Minute), at.Add(3 * time.Minute)}
	for i, m := range state.Messages {
		if !m.ConfirmedAt.Equal(wantConfirmed[i]) {
			t.Errorf("message %s confirmed at %v, want %v", m.ID, m.ConfirmedAt, wantConfirmed[i])
		}
	}

	project := ids.New[ids.ProjectID]()
	e := startInput(newKey(), agent.KindEngineer, agent.Owner{Project: project, Item: ids.New[ids.ItemID]()})
	f.begin(t, f.ctxA, e)
	if _, _, err = f.store.RecordMessage(f.ctxA, e.Run, user); err != nil {
		t.Fatal(err)
	}
	for _, msg := range []agent.MessageID{e.FirstInput, user.ID} {
		if err = f.store.RecordMessageConfirmed(f.ctxA, e.Run, msg, at); err != nil {
			t.Fatal(err)
		}
	}
	if got := f.streamChanges(t, f.ctxA, agent.ProjectStream(project)); len(got) != 0 {
		t.Errorf("an engineer's confirmations appended %+v", got)
	}
	if got := f.streamChanges(t, f.ctxA, agent.AssistantStream); len(got) != 2 {
		t.Errorf("an engineer's confirmations reached the assistant stream: %+v", got)
	}

	err = f.store.RecordMessageConfirmed(f.ctxA, in.Run, "m-missing", at)
	if !errors.Is(err, agent.ErrInvalidRequest) || !strings.Contains(err.Error(), "m-missing") {
		t.Errorf("unknown message: err = %v, want ErrInvalidRequest naming m-missing", err)
	}
	if err = f.store.RecordMessageConfirmed(f.ctxB, in.Run, user.ID, at); !errors.Is(err, agent.ErrUnknownRun) {
		t.Errorf("the other tenant's run: err = %v, want ErrUnknownRun", err)
	}
}

// TestRecordStopLevels checks that each stop level is first once, that the
// run's stop time is the first stop's, and the flags of interrupt and
// terminate.
func TestRecordStopLevels(t *testing.T) {
	f := newWriteFixture(t)
	in := startInput(newKey(), agent.KindEngineer, engineerOwner())
	f.begin(t, f.ctxA, in)
	at := t0.Add(time.Hour).In(time.FixedZone("east", 3600))

	steps := []struct {
		level port.StopLevel
		at    time.Time
		first bool
	}{
		{port.StopLevelInterrupt, at, true},
		{port.StopLevelStop, at.Add(time.Minute), true},
		{port.StopLevelStop, at.Add(2 * time.Minute), false},
		{port.StopLevelInterrupt, at.Add(3 * time.Minute), false},
		{port.StopLevelTerminate, at.Add(4 * time.Minute), true},
		{port.StopLevelTerminate, at.Add(5 * time.Minute), false},
	}
	for i, s := range steps {
		first, err := f.store.RecordStop(f.ctxA, in.Run, s.level, s.at)
		if err != nil || first != s.first {
			t.Errorf("step %d RecordStop(%s) = %v, %v; want %v, nil", i, s.level, first, err, s.first)
		}
		if i != 0 {
			continue
		}
		rec, err := f.store.Run(f.ctxA, nil, in.Run)
		if err != nil || !rec.Interrupted || !rec.StopRequestedAt.IsZero() || rec.TerminatedByUser {
			t.Errorf("after an interrupt: %+v, %v; want interrupted only", rec, err)
		}
	}
	rec, err := f.store.Run(f.ctxA, nil, in.Run)
	if err != nil {
		t.Fatal(err)
	}
	if !rec.StopRequestedAt.Equal(at.Add(time.Minute)) || !rec.Interrupted || !rec.TerminatedByUser {
		t.Errorf("run stop time %v interrupted %v terminated %v; want %v, true, true",
			rec.StopRequestedAt, rec.Interrupted, rec.TerminatedByUser, at.Add(time.Minute))
	}
	if r := f.runRow(t, f.ctxA, in.Run); !storedUTC(r.StopRequestedAt) {
		t.Errorf("stop time stored as %v, want UTC", r.StopRequestedAt)
	}

	if _, err = f.store.RecordStop(f.ctxA, in.Run, "pause", at); !errors.Is(err, agent.ErrInvalidRequest) {
		t.Errorf("invalid level: err = %v, want ErrInvalidRequest", err)
	}
	if _, err = f.store.RecordStop(f.ctxA, ids.New[ids.RunID](), port.StopLevelStop, at); !errors.Is(err, agent.ErrUnknownRun) {
		t.Errorf("unknown run: err = %v, want ErrUnknownRun", err)
	}
	if _, err = f.store.RecordStop(f.ctxB, in.Run, port.StopLevelStop, at); !errors.Is(err, agent.ErrUnknownRun) {
		t.Errorf("the other tenant's run: err = %v, want ErrUnknownRun", err)
	}
}
