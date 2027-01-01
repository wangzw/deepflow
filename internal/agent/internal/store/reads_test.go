package store

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/money"
)

// testSeq is a changeseq.Seq that counts bumps.
type testSeq struct{ n atomic.Uint64 }

func (s *testSeq) ChangeSeq() uint64 { return s.n.Load() }
func (s *testSeq) Bump()             { s.n.Add(1) }

func (s *testSeq) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	for {
		if n := s.n.Load(); n > seen {
			return n, nil
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
}

// execDouble is a port.Exec that answers CommandActivity from a map and
// records the calls. With probe set, each call also tries a write in the
// transaction it is given and records the error.
type execDouble struct {
	port.Exec
	mu        sync.Mutex
	activity  map[ids.CommandID]time.Time
	calls     [][]ids.CommandID
	inTx      []bool
	probe     bool
	probeErrs []error
}

func (e *execDouble) CommandActivity(_ context.Context, tx *gorm.DB, cmds []ids.CommandID) (map[ids.CommandID]time.Time, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls = append(e.calls, slices.Clone(cmds))
	_, ok := tx.Statement.ConnPool.(gorm.TxCommitter)
	e.inTx = append(e.inTx, ok)
	if e.probe {
		// The refusal is the expected result and is checked, so it is not logged.
		quiet := tx.Session(&gorm.Session{Logger: tx.Logger.LogMode(logger.Silent)})
		probe := &RunChangeRow{Stream: agent.ProjectStream(ids.New[ids.ProjectID]()), Seq: 1, Kind: agent.ChangeSessionEnded, At: t0}
		e.probeErrs = append(e.probeErrs, quiet.Create(probe).Error)
	}
	out := make(map[ids.CommandID]time.Time)
	for _, c := range cmds {
		if at, ok := e.activity[c]; ok {
			out[c] = at
		}
	}
	return out, nil
}

type fixture struct {
	store      *Store
	handle     *gorm.DB
	seq        *testSeq
	exec       *execDouble
	ctxA, ctxB context.Context
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{handle: openDB(t), seq: &testSeq{}, exec: &execDouble{activity: map[ids.CommandID]time.Time{}}}
	f.ctxA, f.ctxB = tenantContexts(t)
	f.store = New(f.handle, f.seq, f.exec, nil)
	return f
}

// put writes rows in the tenant of ctx.
func (f *fixture) put(t *testing.T, ctx context.Context, rows ...any) {
	t.Helper()
	for _, r := range rows {
		if err := f.handle.WithContext(ctx).Create(r).Error; err != nil {
			t.Fatalf("create %T: %v", r, err)
		}
	}
}

func newSession(kind agent.SessionKind, project ids.ProjectID, item ids.ItemID, created time.Time) *SessionRow {
	return &SessionRow{
		ID: ids.New[ids.SessionID](), Kind: kind, ProjectID: project, ItemID: item,
		State: agent.SessionIdle, CreatedAt: created,
	}
}

func newRun(session ids.SessionID, started time.Time) *RunRow {
	return &RunRow{ID: ids.New[ids.RunID](), SessionID: session, StartedAt: started}
}

// end turns r into an ended run.
func (r *RunRow) end(at time.Time) *RunRow {
	r.EndedAt = &at
	r.OutcomeKind = ptr(agent.OutcomeValidResult)
	r.Outcome = &agent.Outcome{Kind: agent.OutcomeValidResult}
	return r
}

func runIDs(rs []agent.RunRecord) []ids.RunID {
	out := make([]ids.RunID, len(rs))
	for i, r := range rs {
		out[i] = r.ID
	}
	return out
}

// TestRunChangesPaging checks RunChanges for both stream forms: positions
// after a value, ascending, at most limit, per tenant, an unknown project
// stream and the refused inputs.
func TestRunChangesPaging(t *testing.T) {
	f := newFixture(t)
	project := ids.New[ids.ProjectID]()
	for _, stream := range []agent.ChangeStream{agent.AssistantStream, agent.ProjectStream(project)} {
		for seq := uint64(1); seq <= 7; seq++ {
			f.put(t, f.ctxA, &RunChangeRow{Stream: stream, Seq: seq, Kind: agent.ChangeSessionEnded, At: t0, SessionID: "a"})
		}
		f.put(t, f.ctxB, &RunChangeRow{Stream: stream, Seq: 1, Kind: agent.ChangeSessionEnded, At: t0, SessionID: "b"})

		var seen []uint64
		for after := uint64(0); ; {
			page, err := f.store.RunChanges(f.ctxA, nil, stream, after, 3)
			if err != nil {
				t.Fatalf("%s after %d: %v", stream, after, err)
			}
			if len(page) == 0 {
				break
			}
			if len(page) > 3 {
				t.Fatalf("%s: page of %d exceeds limit", stream, len(page))
			}
			for _, c := range page {
				if c.Stream != stream || c.Session != "a" || c.Kind != agent.ChangeSessionEnded || !c.At.Equal(t0) {
					t.Errorf("%s: unexpected change %+v", stream, c)
				}
				seen = append(seen, c.Seq)
				after = c.Seq
			}
		}
		if want := []uint64{1, 2, 3, 4, 5, 6, 7}; !slices.Equal(seen, want) {
			t.Errorf("%s: positions %v, want %v", stream, seen, want)
		}
		if page, err := f.store.RunChanges(f.ctxB, nil, stream, 0, 10); err != nil || len(page) != 1 || page[0].Session != "b" {
			t.Errorf("%s: tenant B reads %+v, err %v", stream, page, err)
		}
		if page, err := f.store.RunChanges(f.ctxA, nil, stream, 7, 10); err != nil || len(page) != 0 {
			t.Errorf("%s: after the last position: %+v, err %v", stream, page, err)
		}
	}

	if page, err := f.store.RunChanges(f.ctxA, nil, agent.ProjectStream(ids.New[ids.ProjectID]()), 0, 5); err != nil || len(page) != 0 {
		t.Errorf("unknown project stream: %+v, err %v", page, err)
	}
	for name, c := range map[string]struct {
		stream agent.ChangeStream
		limit  int
	}{
		"zero limit":     {agent.AssistantStream, 0},
		"negative limit": {agent.AssistantStream, -1},
		"bad stream":     {"nonsense", 5},
		"bad project":    {"project:not-a-uuid", 5},
	} {
		if _, err := f.store.RunChanges(f.ctxA, nil, c.stream, 0, c.limit); !errors.Is(err, agent.ErrInvalidRequest) {
			t.Errorf("%s: err = %v, want ErrInvalidRequest", name, err)
		}
	}
}

// generated is a set of sessions and runs covering every filter value.
type generated struct {
	projects []ids.ProjectID
	items    []ids.ItemID
	sandbox  []ids.SandboxID
}

func generate(t *testing.T, f *fixture) generated {
	t.Helper()
	g := generated{
		projects: []ids.ProjectID{ids.New[ids.ProjectID](), ids.New[ids.ProjectID](), ids.New[ids.ProjectID]()},
		items:    []ids.ItemID{ids.New[ids.ItemID](), ids.New[ids.ItemID](), ids.New[ids.ItemID]()},
		sandbox:  []ids.SandboxID{"", ids.New[ids.SandboxID](), ids.New[ids.SandboxID]()},
	}
	rng := rand.New(rand.NewPCG(7, 11))
	kinds := []agent.SessionKind{agent.KindArchitect, agent.KindEngineer, agent.KindReviewer, agent.KindDispatcher, agent.KindTriager}
	states := []agent.SessionState{agent.SessionIdle, agent.SessionRunning, agent.SessionEnded}
	// Fractional seconds exercise the comparison of stored times at the window edges.
	at := func(n int) time.Time { return t0.Add(time.Duration(n) * 500 * time.Millisecond) }
	for i := range 30 {
		s := newSession(kinds[rng.IntN(len(kinds))], g.projects[rng.IntN(3)], "", at(i))
		if s.Kind == agent.KindArchitect || s.Kind == agent.KindEngineer || s.Kind == agent.KindReviewer {
			s.ItemID = g.items[rng.IntN(3)]
		}
		s.State = states[rng.IntN(3)]
		s.SandboxID = g.sandbox[rng.IntN(3)]
		f.put(t, f.ctxA, s)
		for j := range 1 + rng.IntN(3) {
			r := newRun(s.ID, at(i).Add(time.Duration(j)*time.Millisecond))
			if rng.IntN(3) > 0 {
				r.end(at(rng.IntN(40)))
			}
			f.put(t, f.ctxA, r)
		}
	}
	// Tenant B holds rows that must never show up.
	sb := newSession(agent.KindEngineer, g.projects[0], g.items[0], t0)
	f.put(t, f.ctxB, sb, newRun(sb.ID, t0))
	return g
}

// TestRunsMatchQuery checks that Runs selects exactly what RunQuery.Matches
// accepts over a generated set, for every filter, the running and ended
// switches and both window edges, in start order.
func TestRunsMatchQuery(t *testing.T) {
	f := newFixture(t)
	g := generate(t, f)
	all, err := f.store.Runs(f.ctxA, nil, agent.RunQuery{Running: true, Ended: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(all) < 40 {
		t.Fatalf("only %d runs generated", len(all))
	}
	if !slices.IsSortedFunc(all, func(a, b agent.RunRecord) int {
		if c := a.StartedAt.Compare(b.StartedAt); c != 0 {
			return c
		}
		return cmpString(string(a.ID), string(b.ID))
	}) {
		t.Fatal("runs are not ordered by start time, then identifier")
	}
	edge := func(n int) time.Time { return t0.Add(time.Duration(n) * 500 * time.Millisecond) }
	var edges []time.Time
	for _, r := range all {
		if !r.EndedAt.IsZero() && len(edges) < 6 {
			edges = append(edges, r.EndedAt)
		}
	}

	queries := []agent.RunQuery{
		{Running: true},
		{Ended: true},
		{Running: true, Ended: true},
		{Running: true, Ended: true, Runs: []ids.RunID{all[0].ID, all[5].ID, "missing"}},
		{Running: true, Ended: true, Sessions: []ids.SessionID{all[1].Session, all[9].Session}},
		{Running: true, Ended: true, Projects: g.projects[:1]},
		{Running: true, Ended: true, Projects: g.projects[1:]},
		{Running: true, Ended: true, Items: g.items[:2]},
		{Running: true, Ended: true, Items: []ids.ItemID{""}},
		{Running: true, Ended: true, Kinds: []agent.SessionKind{agent.KindEngineer, agent.KindTriager}},
		{Running: true, Ended: true, Projects: g.projects[:2], Kinds: []agent.SessionKind{agent.KindArchitect}, Items: g.items},
		{Running: true, Ended: true, Sessions: []ids.SessionID{all[1].Session}, Projects: g.projects},
		{Running: true, Ended: true, Projects: []ids.ProjectID{"none"}},
		{Ended: true, EndedFrom: edge(10)},
		{Ended: true, EndedTo: edge(10)},
		{Ended: true, EndedFrom: edge(5), EndedTo: edge(25)},
		{Running: true, Ended: true, EndedFrom: edge(5), EndedTo: edge(25), Kinds: []agent.SessionKind{agent.KindEngineer}},
		{Running: true, EndedFrom: edge(5), EndedTo: edge(25)},
	}
	// A session list longer than one IN list, naming one session in two of them.
	long := []ids.SessionID{all[2].Session}
	for range inChunk - 1 {
		long = append(long, ids.New[ids.SessionID]())
	}
	queries = append(queries, agent.RunQuery{Running: true, Ended: true, Sessions: append(long, all[2].Session)})
	for _, e := range edges {
		queries = append(queries,
			agent.RunQuery{Ended: true, EndedFrom: e},
			agent.RunQuery{Ended: true, EndedTo: e},
			agent.RunQuery{Ended: true, EndedFrom: e, EndedTo: e.Add(time.Nanosecond)},
			agent.RunQuery{Running: true, Ended: true, EndedFrom: e.Add(-time.Millisecond), EndedTo: e},
		)
	}
	selected := 0
	for i, q := range queries {
		var want []ids.RunID
		for _, r := range all {
			if q.Matches(r) {
				want = append(want, r.ID)
			}
		}
		got, err := f.store.Runs(f.ctxA, nil, q)
		if err != nil {
			t.Fatalf("query %d %+v: %v", i, q, err)
		}
		if !slices.Equal(runIDs(got), want) {
			t.Errorf("query %d %+v: %d runs, want %d (Matches)", i, q, len(got), len(want))
		}
		selected += len(want)
	}
	if selected == 0 {
		t.Fatal("no query selected a run")
	}
	for _, q := range []agent.RunQuery{{}, {Running: true, Kinds: []agent.SessionKind{"bogus"}}, {Ended: true, EndedFrom: edge(9), EndedTo: edge(1)}} {
		if _, err := f.store.Runs(f.ctxA, nil, q); !errors.Is(err, agent.ErrInvalidRequest) {
			t.Errorf("query %+v: err = %v, want ErrInvalidRequest", q, err)
		}
	}
	if other, err := f.store.Runs(f.ctxB, nil, agent.RunQuery{Running: true, Ended: true}); err != nil || len(other) != 1 {
		t.Errorf("tenant B reads %d runs, err %v; want its one", len(other), err)
	}
}

func cmpString(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// TestSessionsMatchQuery checks that Sessions selects exactly what
// SessionQuery.Matches accepts over a generated set, in creation order, with
// each session's runs in start order.
func TestSessionsMatchQuery(t *testing.T) {
	f := newFixture(t)
	g := generate(t, f)
	all, err := f.store.Sessions(f.ctxA, nil, agent.SessionQuery{})
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 30 {
		t.Fatalf("%d sessions, want 30", len(all))
	}
	runs, err := f.store.Runs(f.ctxA, nil, agent.RunQuery{Running: true, Ended: true})
	if err != nil {
		t.Fatal(err)
	}
	bySession := map[ids.SessionID][]ids.RunID{}
	for _, r := range runs {
		bySession[r.Session] = append(bySession[r.Session], r.ID)
	}
	for _, s := range all {
		if !slices.Equal(s.Runs, bySession[s.ID]) {
			t.Errorf("session %s: runs %v, want %v", s.ID, s.Runs, bySession[s.ID])
		}
	}

	queries := []agent.SessionQuery{
		{Sessions: []ids.SessionID{all[0].ID, all[7].ID, "missing"}},
		{Projects: g.projects[:1]},
		{Items: g.items[:2]},
		{Items: []ids.ItemID{""}},
		{Kinds: []agent.SessionKind{agent.KindEngineer, agent.KindDispatcher}},
		{States: []agent.SessionState{agent.SessionRunning}},
		{States: []agent.SessionState{agent.SessionIdle, agent.SessionEnded}},
		{Sandboxes: g.sandbox[:1]},
		{Sandboxes: g.sandbox[1:]},
		{Projects: g.projects[1:], Kinds: []agent.SessionKind{agent.KindReviewer, agent.KindArchitect}, States: []agent.SessionState{agent.SessionIdle}},
		{Sessions: []ids.SessionID{all[3].ID}, Projects: []ids.ProjectID{"none"}},
	}
	selected := 0
	for i, q := range queries {
		var want []ids.SessionID
		for _, s := range all {
			if q.Matches(s) {
				want = append(want, s.ID)
			}
		}
		got, err := f.store.Sessions(f.ctxA, nil, q)
		if err != nil {
			t.Fatalf("query %d: %v", i, err)
		}
		var ids []ids.SessionID
		for _, s := range got {
			ids = append(ids, s.ID)
		}
		if !slices.Equal(ids, want) {
			t.Errorf("query %d %+v: %d sessions, want %d (Matches)", i, q, len(got), len(want))
		}
		selected += len(want)
	}
	if selected == 0 {
		t.Fatal("no query selected a session")
	}
	for _, q := range []agent.SessionQuery{{Kinds: []agent.SessionKind{"bogus"}}, {States: []agent.SessionState{"bogus"}}} {
		if _, err := f.store.Sessions(f.ctxA, nil, q); !errors.Is(err, agent.ErrInvalidRequest) {
			t.Errorf("query %+v: err = %v, want ErrInvalidRequest", q, err)
		}
	}
	if other, err := f.store.Sessions(f.ctxB, nil, agent.SessionQuery{}); err != nil || len(other) != 1 {
		t.Errorf("tenant B reads %d sessions, err %v; want its one", len(other), err)
	}
}

// TestRecordReadsNotFound checks the not-found sentinels, also for a record
// that exists in the other tenant.
func TestRecordReadsNotFound(t *testing.T) {
	f := newFixture(t)
	s := newSession(agent.KindDispatcher, ids.New[ids.ProjectID](), "", t0)
	r := newRun(s.ID, t0)
	f.put(t, f.ctxB, s, r)
	f.put(t, f.ctxB, &QuestionRow{ID: "q1", RunID: r.ID, SessionID: s.ID, AskedAt: t0})

	if _, err := f.store.Run(f.ctxB, nil, r.ID); err != nil {
		t.Fatalf("Run in its tenant: %v", err)
	}
	if _, err := f.store.Session(f.ctxB, nil, s.ID); err != nil {
		t.Fatalf("Session in its tenant: %v", err)
	}
	if q, err := f.store.Question(f.ctxB, nil, "q1"); err != nil || q.Answer != nil {
		t.Fatalf("Question in its tenant: %+v, %v", q, err)
	}
	for _, ctx := range []context.Context{f.ctxA} {
		if _, err := f.store.Run(ctx, nil, r.ID); !errors.Is(err, agent.ErrUnknownRun) {
			t.Errorf("Run: err = %v, want ErrUnknownRun", err)
		}
		if _, err := f.store.Session(ctx, nil, s.ID); !errors.Is(err, agent.ErrUnknownSession) {
			t.Errorf("Session: err = %v, want ErrUnknownSession", err)
		}
		if _, err := f.store.Question(ctx, nil, "q1"); !errors.Is(err, agent.ErrUnknownQuestion) {
			t.Errorf("Question: err = %v, want ErrUnknownQuestion", err)
		}
	}
	if _, err := f.store.Run(f.ctxB, nil, "missing"); !errors.Is(err, agent.ErrUnknownRun) {
		t.Errorf("Run missing: err = %v, want ErrUnknownRun", err)
	}
}

// TestReadsUseCallerTransaction checks that a read given the caller's
// transaction sees that transaction's uncommitted write, that a nil one reads
// only committed data in a read-only transaction of its own, and that a handle
// that is not a transaction is refused. The exec double's write probe tells a
// read-only transaction from a writable one.
func TestReadsUseCallerTransaction(t *testing.T) {
	f := newFixture(t)
	s := newSession(agent.KindDispatcher, ids.New[ids.ProjectID](), "", t0)
	f.put(t, f.ctxA, s)
	f.exec.probe = true

	r := newRun(s.ID, t0)
	r.CommandID = "cmd"
	errRollback := errors.New("roll back")
	err := db.Transact(f.ctxA, f.handle, func(ctx context.Context, tx *gorm.DB) error {
		if err := tx.Create(r).Error; err != nil {
			return err
		}
		if err := tx.Create(&RunChangeRow{Stream: agent.AssistantStream, Seq: 1, Kind: agent.ChangeSessionEnded, At: t0}).Error; err != nil {
			return err
		}
		if got, err := f.store.Run(ctx, tx, r.ID); err != nil || got.ID != r.ID {
			t.Errorf("Run in the caller's transaction: %+v, %v", got, err)
		}
		if got, err := f.store.Runs(ctx, tx, agent.RunQuery{Running: true}); err != nil || len(got) != 1 {
			t.Errorf("Runs in the caller's transaction: %d runs, %v", len(got), err)
		}
		if got, err := f.store.Session(ctx, tx, s.ID); err != nil || !slices.Equal(got.Runs, []ids.RunID{r.ID}) {
			t.Errorf("Session in the caller's transaction: %+v, %v", got, err)
		}
		if got, err := f.store.RunChanges(ctx, tx, agent.AssistantStream, 0, 5); err != nil || len(got) != 1 {
			t.Errorf("RunChanges in the caller's transaction: %d, %v", len(got), err)
		}
		return errRollback
	})
	if !errors.Is(err, errRollback) {
		t.Fatalf("the caller's transaction: %v, want the rollback", err)
	}
	if n := len(f.exec.inTx); n == 0 || !f.exec.inTx[n-1] {
		t.Errorf("CommandActivity did not get a transaction: %v", f.exec.inTx)
	}
	if len(f.exec.probeErrs) == 0 || slices.ContainsFunc(f.exec.probeErrs, func(err error) bool { return err != nil }) {
		t.Errorf("writes in the caller's transaction: %v, want every one accepted", f.exec.probeErrs)
	}

	if _, err := f.store.Run(f.ctxA, nil, r.ID); !errors.Is(err, agent.ErrUnknownRun) {
		t.Errorf("Run after rollback: err = %v, want ErrUnknownRun", err)
	}

	f.exec.inTx, f.exec.probeErrs = nil, nil
	f.put(t, f.ctxA, func() any { r2 := newRun(s.ID, t0); r2.CommandID = "cmd2"; return r2 }())
	if _, err := f.store.Runs(f.ctxA, nil, agent.RunQuery{Running: true}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(f.exec.inTx, []bool{true}) {
		t.Errorf("a read without a transaction ran CommandActivity outside one: %v", f.exec.inTx)
	}
	if len(f.exec.probeErrs) != 1 || f.exec.probeErrs[0] == nil {
		t.Errorf("writes in the store's own transaction: %v, want one refused", f.exec.probeErrs)
	}

	if _, err := f.store.Run(f.ctxA, f.handle, "x"); !errors.Is(err, dbtx.ErrNotTransaction) {
		t.Errorf("a handle that is not a transaction: err = %v, want ErrNotTransaction", err)
	}
}

// TestRunRecordLastOutput checks that a run record is complete, that
// LastOutputAt comes from one CommandActivity call per read, and that it is
// zero for a run without a command and a command without output.
func TestRunRecordLastOutput(t *testing.T) {
	f := newFixture(t)
	project, item := ids.New[ids.ProjectID](), ids.New[ids.ItemID]()
	s := newSession(agent.KindEngineer, project, item, t0)
	f.put(t, f.ctxA, s)
	withOutput := newRun(s.ID, t0)
	withOutput.CommandID = "c-out"
	withOutput.AllowedKinds = []string{"a"}
	withOutput.Credentials = []string{"github"}
	withOutput.StopRequestedAt = ptr(t0.Add(time.Second))
	withOutput.Interrupted = true
	withOutput.TerminatedByUser = true
	withOutput.ModelName = "opus"
	withOutput.UsageSource = agent.UsageSourceTotal
	withOutput.UsageCost = ptr(money.MicroUSD(42))
	withOutput.UsagePossiblyLow = true
	withOutput.end(t0.Add(time.Minute))
	silent := newRun(s.ID, t0.Add(time.Second))
	silent.CommandID = "c-silent"
	noCommand := newRun(s.ID, t0.Add(2*time.Second))
	f.put(t, f.ctxA, withOutput, silent, noCommand,
		&RunModelUsageRow{RunID: withOutput.ID, Role: UsageRoleUsage, ModelName: "sonnet", InputTokens: 1, OutputTokens: 2, CacheReadTokens: 3, CacheWriteTokens: 4},
		&RunModelUsageRow{RunID: withOutput.ID, Role: UsageRoleUsage, ModelName: "opus", InputTokens: 5},
		&RunModelUsageRow{RunID: withOutput.ID, Role: UsageRoleEnd, ModelName: "opus", InputTokens: 99},
	)
	last := t0.Add(30 * time.Second)
	f.exec.activity["c-out"] = last

	got, err := f.store.Runs(f.ctxA, nil, agent.RunQuery{Running: true, Ended: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || len(f.exec.calls) != 1 {
		t.Fatalf("%d runs, %d CommandActivity calls; want 3 and 1", len(got), len(f.exec.calls))
	}
	if c := f.exec.calls[0]; len(c) != 2 {
		t.Errorf("CommandActivity asked for %v, want the two commands", c)
	}
	a, b, c := got[0], got[1], got[2]
	if !a.LastOutputAt.Equal(last) || !b.LastOutputAt.IsZero() || !c.LastOutputAt.IsZero() {
		t.Errorf("LastOutputAt = %v, %v, %v; want %v, zero, zero", a.LastOutputAt, b.LastOutputAt, c.LastOutputAt, last)
	}
	wantUsage := &agent.RunUsage{
		Usage: agent.Usage{Cost: 42, Models: []agent.ModelUsage{
			{Model: "opus", Tokens: agent.Tokens{Input: 5}},
			{Model: "sonnet", Tokens: agent.Tokens{Input: 1, Output: 2, CacheRead: 3, CacheWrite: 4}},
		}},
		Source: agent.UsageSourceTotal, PossiblyLow: true,
	}
	if !equalJSONLike(a.Usage, wantUsage) {
		t.Errorf("Usage = %+v, want %+v", a.Usage, wantUsage)
	}
	if b.Usage != nil || c.Usage != nil {
		t.Errorf("runs without usage have Usage %+v, %+v", b.Usage, c.Usage)
	}
	wantOwner := agent.Owner{Project: project, Item: item}
	if a.Session != s.ID || a.Kind != agent.KindEngineer || a.Owner != wantOwner || a.Layer != agent.LayerUnit ||
		a.CommandID != "c-out" || !a.StartedAt.Equal(t0) || !a.EndedAt.Equal(t0.Add(time.Minute)) ||
		a.Outcome == nil || a.Outcome.Kind != agent.OutcomeValidResult || !a.Interrupted || !a.TerminatedByUser ||
		a.Model != "opus" || !a.StopRequestedAt.Equal(t0.Add(time.Second)) ||
		!slices.Equal(a.AllowedKinds, []string{"a"}) || !slices.Equal(a.Credentials, []string{"github"}) {
		t.Errorf("incomplete record %+v", a)
	}
	if b.Outcome != nil || !b.EndedAt.IsZero() || !b.StopRequestedAt.IsZero() {
		t.Errorf("running run has %+v", b)
	}
	f.exec.calls = nil
	if one, err := f.store.Run(f.ctxA, nil, noCommand.ID); err != nil || len(f.exec.calls) != 0 || !one.LastOutputAt.IsZero() {
		t.Errorf("run without a command: %+v, %d calls, %v", one, len(f.exec.calls), err)
	}
}

func equalJSONLike(a, b *agent.RunUsage) bool {
	if a == nil || b == nil {
		return a == b
	}
	return fmt.Sprintf("%+v", *a) == fmt.Sprintf("%+v", *b)
}
