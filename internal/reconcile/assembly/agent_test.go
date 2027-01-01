package assembly

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external/externaltest"
	"github.com/wangzw/deepflow/internal/reconcile"
)

const (
	sess3   = ids.SessionID("00000002-0000-4000-8000-000000000003")
	sess4   = ids.SessionID("00000002-0000-4000-8000-000000000004")
	sess5   = ids.SessionID("00000002-0000-4000-8000-000000000005")
	sess6   = ids.SessionID("00000002-0000-4000-8000-000000000006")
	sess7   = ids.SessionID("00000002-0000-4000-8000-000000000007")
	run2    = ids.RunID("00000003-0000-4000-8000-000000000002")
	run3    = ids.RunID("00000003-0000-4000-8000-000000000003")
	box1    = ids.SandboxID("00000006-0000-4000-8000-000000000001")
	box2    = ids.SandboxID("00000006-0000-4000-8000-000000000002")
	box3    = ids.SandboxID("00000006-0000-4000-8000-000000000003")
	box9    = ids.SandboxID("00000006-0000-4000-8000-000000000009")
	report1 = ids.ReportID("00000007-0000-4000-8000-000000000001")
	conv1   = ids.ConversationID("00000008-0000-4000-8000-000000000001")
	conv2   = ids.ConversationID("00000008-0000-4000-8000-000000000002")
	subm1   = ids.SubmissionID("00000009-0000-4000-8000-000000000001")
	quest1  = agent.QuestionID("question-1")
	quest2  = agent.QuestionID("question-2")
)

// agentCall is one query the agent source made.
type agentCall struct {
	method string
	tx     *gorm.DB
	tenant tenant.ID
	args   []any
}

// agentRecords is agent's record reads over fixed records. Sessions and Runs
// select with agent's own queries; RunChanges gives the changes of a stream
// after a sequence number, or from the first when ignoreAfter is set. Every
// call is noted, and a method named in fail returns that error.
type agentRecords struct {
	agent.RecordReads
	sessions    []agent.SessionRecord
	runs        []agent.RunRecord
	questions   []agent.QuestionRecord
	changes     []agent.RunChange
	ignoreAfter bool
	fail        map[string]error
	calls       []agentCall
}

func (a *agentRecords) note(ctx context.Context, tx *gorm.DB, method string, args ...any) error {
	id, _ := tenant.FromContext(ctx)
	a.calls = append(a.calls, agentCall{method: method, tx: tx, tenant: id, args: args})
	return a.fail[method]
}

func (a *agentRecords) Sessions(ctx context.Context, tx *gorm.DB, q agent.SessionQuery) ([]agent.SessionRecord, error) {
	if err := a.note(ctx, tx, "Sessions", q); err != nil {
		return nil, err
	}
	if err := q.Validate(); err != nil {
		return nil, err
	}
	var out []agent.SessionRecord
	for _, s := range a.sessions {
		if q.Matches(s) {
			out = append(out, s)
		}
	}
	return out, nil
}

func (a *agentRecords) Session(ctx context.Context, tx *gorm.DB, id ids.SessionID) (agent.SessionRecord, error) {
	if err := a.note(ctx, tx, "Session", id); err != nil {
		return agent.SessionRecord{}, err
	}
	for _, s := range a.sessions {
		if s.ID == id {
			return s, nil
		}
	}
	return agent.SessionRecord{}, agent.ErrUnknownSession
}

func (a *agentRecords) Runs(ctx context.Context, tx *gorm.DB, q agent.RunQuery) ([]agent.RunRecord, error) {
	if err := a.note(ctx, tx, "Runs", q); err != nil {
		return nil, err
	}
	if err := q.Validate(); err != nil {
		return nil, err
	}
	var out []agent.RunRecord
	for _, r := range a.runs {
		if q.Matches(r) {
			out = append(out, r)
		}
	}
	return out, nil
}

func (a *agentRecords) Question(ctx context.Context, tx *gorm.DB, id agent.QuestionID) (agent.QuestionRecord, error) {
	if err := a.note(ctx, tx, "Question", id); err != nil {
		return agent.QuestionRecord{}, err
	}
	for _, q := range a.questions {
		if q.ID == id {
			return q, nil
		}
	}
	return agent.QuestionRecord{}, agent.ErrUnknownQuestion
}

func (a *agentRecords) RunChanges(ctx context.Context, tx *gorm.DB, stream agent.ChangeStream, after uint64, limit int) ([]agent.RunChange, error) {
	if err := a.note(ctx, tx, "RunChanges", stream, after, limit); err != nil {
		return nil, err
	}
	if limit <= 0 {
		return nil, fmt.Errorf("%w: limit %d is not positive", agent.ErrInvalidRequest, limit)
	}
	var out []agent.RunChange
	for _, c := range a.changes {
		if c.Stream == stream && (a.ignoreAfter || c.Seq > after) && len(out) < limit {
			out = append(out, c)
		}
	}
	return out, nil
}

// agentRig is an agent source over agentRecords and the project lister of an
// externalRig.
type agentRig struct {
	*externalRig
	rec    *agentRecords
	source *agentSource
}

func newAgentRig(t *testing.T) *agentRig {
	t.Helper()
	r := &agentRig{externalRig: newExternalRig(t), rec: &agentRecords{}}
	r.source = newAgentSource(r.lister, r.rec)
	return r
}

// method returns the arguments of each call of method, in order.
func (r *agentRig) method(name string) [][]any {
	var out [][]any
	for _, c := range r.rec.calls {
		if c.method == name {
			out = append(out, c.args)
		}
	}
	return out
}

// sessionRec is the session id of kind k owned by o, in state st, holding box.
func sessionRec(id ids.SessionID, k agent.SessionKind, o agent.Owner, st agent.SessionState, box ids.SandboxID) agent.SessionRecord {
	return agent.SessionRecord{ID: id, Kind: k, Owner: o, State: st, SandboxID: box, CreatedAt: at(0)}
}

// unitOwner owns a session through item id of project p.
func unitOwner(p ids.ProjectID, id ids.ItemID) agent.Owner { return agent.Owner{Project: p, Item: id} }

// TestAgentFacts checks the sessions and runs the agent source reads: every
// session that has not ended with its kind, owner and state, an ended
// session only when it holds a listed sandbox, the runs in progress, and
// zero times, or the end of a session that has not ended, as nil.
func TestAgentFacts(t *testing.T) {
	sessionObj := func(p ids.ProjectID, id ids.SessionID) reconcile.Object {
		return obj(reconcile.ObjectSession, p, string(id))
	}

	t.Run("states and owners", func(t *testing.T) {
		r := newAgentRig(t)
		r.rec.sessions = []agent.SessionRecord{
			sessionRec(sess1, agent.KindEngineer, unitOwner(projA, unit1), agent.SessionRunning, box1),
			sessionRec(sess2, agent.KindReviewer, agent.Owner{Project: projA, Item: unit2, Submission: subm1}, agent.SessionIdle, box2),
			sessionRec(sess3, agent.KindArchitect, unitOwner(projB, task1), agent.SessionIdle, box3),
			sessionRec(sess4, agent.KindTriager, agent.Owner{Project: projA, Report: report1}, agent.SessionIdle, box1),
			sessionRec(sess5, agent.KindDispatcher, agent.Owner{Project: projB}, agent.SessionRunning, box2),
			sessionRec(sess6, agent.KindAssistant, agent.Owner{Project: projA, Conversation: conv1}, agent.SessionIdle, box3),
			sessionRec(sess7, agent.KindAssistant, agent.Owner{Conversation: conv2}, agent.SessionRunning, box9),
		}
		got, err := r.source.Facts(r.ctx, r.tx, nil)
		if err != nil {
			t.Fatalf("Facts: %v", err)
		}
		want := []reconcile.SessionFact{
			{Object: sessionObj(projA, sess1), Kind: "engineer", Owner: itemObject(projA, unit1), State: "running", Sandbox: box1},
			{Object: sessionObj(projA, sess2), Kind: "reviewer", Owner: itemObject(projA, unit2), State: "idle", Sandbox: box2},
			{Object: sessionObj(projB, sess3), Kind: "architect", Owner: itemObject(projB, task1), State: "idle", Sandbox: box3},
			{Object: sessionObj(projA, sess4), Kind: "triager", Owner: obj(reconcile.ObjectReport, projA, string(report1)), State: "idle", Sandbox: box1},
			{Object: sessionObj(projB, sess5), Kind: "dispatcher", Owner: obj(reconcile.ObjectProject, projB, ""), State: "running", Sandbox: box2},
			{Object: sessionObj(projA, sess6), Kind: "assistant", Owner: obj(reconcile.ObjectProject, projA, ""), State: "idle", Sandbox: box3},
			{Object: sessionObj("", sess7), Kind: "assistant", Owner: obj(reconcile.ObjectService, "", ""), State: "running", Sandbox: box9},
		}
		if !reflect.DeepEqual(got.Sessions, want) {
			t.Errorf("Sessions =\n%+v\nwant\n%+v", got.Sessions, want)
		}
	})

	t.Run("ended sessions holding listed sandboxes only", func(t *testing.T) {
		r := newAgentRig(t)
		ended := func(id ids.SessionID, box ids.SandboxID, m int) agent.SessionRecord {
			s := sessionRec(id, agent.KindEngineer, unitOwner(projA, unit2), agent.SessionEnded, box)
			s.EndedAt = at(m)
			return s
		}
		r.rec.sessions = []agent.SessionRecord{
			sessionRec(sess1, agent.KindEngineer, unitOwner(projA, unit1), agent.SessionIdle, box1),
			ended(sess2, box2, 5),
			ended(sess3, box3, 6),
		}
		open := reconcile.SessionFact{Object: sessionObj(projA, sess1), Kind: "engineer", Owner: itemObject(projA, unit1), State: "idle", Sandbox: box1}
		cases := []struct {
			name   string
			listed []ids.SandboxID
			want   []reconcile.SessionFact
		}{
			{
				name:   "one listed",
				listed: []ids.SandboxID{box2, box9},
				want: []reconcile.SessionFact{open, {
					Object: sessionObj(projA, sess2), Kind: "engineer", Owner: itemObject(projA, unit2),
					State: "ended", EndedAt: ptr(at(5)), Sandbox: box2,
				}},
			},
			{name: "none listed", want: []reconcile.SessionFact{open}},
		}
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				got, err := r.source.Facts(r.ctx, r.tx, c.listed)
				if err != nil {
					t.Fatalf("Facts: %v", err)
				}
				if !reflect.DeepEqual(got.Sessions, c.want) {
					t.Errorf("Sessions =\n%+v\nwant\n%+v", got.Sessions, c.want)
				}
			})
		}
	})

	t.Run("end of a session that has not ended", func(t *testing.T) {
		r := newAgentRig(t)
		resumed := sessionRec(sess1, agent.KindArchitect, unitOwner(projA, task1), agent.SessionRunning, box1)
		resumed.EndedAt = at(4)
		noEnd := sessionRec(sess2, agent.KindEngineer, unitOwner(projA, unit1), agent.SessionEnded, box2)
		r.rec.sessions = []agent.SessionRecord{resumed, noEnd}
		got, err := r.source.Facts(r.ctx, r.tx, []ids.SandboxID{box2})
		if err != nil {
			t.Fatalf("Facts: %v", err)
		}
		if len(got.Sessions) != 2 {
			t.Fatalf("Sessions = %+v, want two", got.Sessions)
		}
		for _, f := range got.Sessions {
			if f.EndedAt != nil {
				t.Errorf("session %s in state %s: EndedAt = %v, want nil", f.Object.ID, f.State, *f.EndedAt)
			}
		}
	})

	t.Run("runs in progress", func(t *testing.T) {
		r := newAgentRig(t)
		r.rec.runs = []agent.RunRecord{
			{
				ID: run1, Session: sess1, Kind: agent.KindEngineer, Owner: unitOwner(projA, unit1),
				StartedAt: at(1), LastOutputAt: at(2), StopRequestedAt: at(3),
			},
			{ID: run2, Session: sess7, Kind: agent.KindAssistant, Owner: agent.Owner{Conversation: conv2}, StartedAt: at(4)},
			{
				ID: run3, Session: sess1, Kind: agent.KindEngineer, Owner: unitOwner(projA, unit1),
				StartedAt: at(0), EndedAt: at(1), Outcome: &agent.Outcome{Kind: agent.OutcomeValidResult},
			},
		}
		got, err := r.source.Facts(r.ctx, r.tx, nil)
		if err != nil {
			t.Fatalf("Facts: %v", err)
		}
		want := []reconcile.RunFact{
			{ID: run1, Project: projA, Session: sess1, StartedAt: at(1), LastOutputAt: ptr(at(2)), StopSentAt: ptr(at(3))},
			{ID: run2, Session: sess7, StartedAt: at(4)},
		}
		if !reflect.DeepEqual(got.Runs, want) {
			t.Errorf("Runs =\n%+v\nwant\n%+v", got.Runs, want)
		}
		queries := r.method("Runs")
		if len(queries) != 1 || !reflect.DeepEqual(queries[0][0], agent.RunQuery{Running: true}) {
			t.Errorf("Runs queries = %+v, want one RunQuery{Running: true}", queries)
		}
	})

	t.Run("records refused", func(t *testing.T) {
		cases := []struct {
			name  string
			setup func(*agentRecords)
			names string
		}{
			{
				name: "run without a start",
				setup: func(a *agentRecords) {
					a.runs = []agent.RunRecord{{ID: run2, Session: sess1, Kind: agent.KindEngineer, Owner: unitOwner(projA, unit1)}}
				},
				names: string(run2),
			},
			{
				name: "session of an unknown kind",
				setup: func(a *agentRecords) {
					a.sessions = []agent.SessionRecord{sessionRec(sess4, "coordinator", unitOwner(projA, unit1), agent.SessionIdle, box1)}
				},
				names: string(sess4),
			},
		}
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				r := newAgentRig(t)
				c.setup(r.rec)
				_, err := r.source.Facts(r.ctx, r.tx, nil)
				if err == nil || !strings.Contains(err.Error(), c.names) {
					t.Errorf("Facts: %v, want an error naming %s", err, c.names)
				}
			})
		}
	})
}

// TestAgentUnprocessed checks that each change of a confirmed project's
// stream after its position names the owner item of its session, a question
// answered the owner item of the asking session, a session owned by no item
// nothing; that a project missing from the positions reads from 0, that every
// page is read, and that a page that does not advance fails the read.
func TestAgentUnprocessed(t *testing.T) {
	r := newAgentRig(t)
	r.confirm(projA, "alpha")
	r.confirm(projB, "beta")
	r.rec.sessions = []agent.SessionRecord{
		sessionRec(sess1, agent.KindEngineer, unitOwner(projA, unit1), agent.SessionIdle, box1),
		sessionRec(sess2, agent.KindEngineer, unitOwner(projA, unit2), agent.SessionRunning, box2),
		sessionRec(sess3, agent.KindArchitect, unitOwner(projA, task1), agent.SessionIdle, box3),
		sessionRec(sess4, agent.KindTriager, agent.Owner{Project: projA, Report: report1}, agent.SessionIdle, box1),
		sessionRec(sess5, agent.KindEngineer, unitOwner(projB, unitB), agent.SessionRunning, box2),
	}
	r.rec.questions = []agent.QuestionRecord{
		{ID: quest1, Run: run2, Session: sess2, Target: task1, TargetProject: projB, AskedAt: at(1)},
		{ID: quest2, Run: run3, Session: sess5, Target: task1, TargetProject: projB, AskedAt: at(2)},
	}
	streamA, streamB := agent.ProjectStream(projA), agent.ProjectStream(projB)
	outcome := func(s agent.ChangeStream, seq uint64, session ids.SessionID) agent.RunChange {
		return agent.RunChange{Stream: s, Seq: seq, Kind: agent.ChangeOutcome, At: at(int(seq)), Run: run1, Session: session}
	}
	r.rec.changes = []agent.RunChange{
		outcome(streamA, 1, sess3),
		outcome(streamA, 2, sess1),
		outcome(streamA, 3, sess4),
		outcome(streamA, 4, sess1),
		{Stream: streamB, Seq: 1, Kind: agent.ChangeQuestionAsked, At: at(1), Run: run2, Session: sess2, Question: quest1},
		{Stream: streamB, Seq: 2, Kind: agent.ChangeQuestionAnswered, At: at(2), Run: run1, Question: quest2},
		outcome(streamB, 3, sess3),
		{Stream: agent.AssistantStream, Seq: 1, Kind: agent.ChangeSessionEnded, At: at(1), Session: sess7},
	}
	r.source.pageSize = 2

	got, err := r.source.Unprocessed(r.ctx, r.tx, reconcile.Positions{projA: 1})
	if err != nil {
		t.Fatalf("Unprocessed: %v", err)
	}
	want := []reconcile.Object{itemObject(projA, unit1), itemObject(projA, unit2), itemObject(projB, unitB), itemObject(projA, task1)}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Unprocessed =\n%+v\nwant\n%+v", got, want)
	}
	reads := r.method("RunChanges")
	wantReads := [][]any{{streamA, uint64(1), 2}, {streamA, uint64(3), 2}, {streamB, uint64(0), 2}, {streamB, uint64(2), 2}}
	if !reflect.DeepEqual(reads, wantReads) {
		t.Errorf("RunChanges reads = %v, want %v", reads, wantReads)
	}

	t.Run("page not advancing", func(t *testing.T) {
		r.rec.ignoreAfter = true
		defer func() { r.rec.ignoreAfter = false }()
		_, err := r.source.Unprocessed(r.ctx, r.tx, reconcile.Positions{projA: 3})
		if err == nil || !strings.Contains(err.Error(), string(projA)) {
			t.Errorf("Unprocessed: %v, want an error naming %s", err, projA)
		}
	})
}

// TestAgentUsesCallerTx checks that the agent source runs every query of
// agent and of the project lister in the caller's tx and tenant, and returns
// each query's error unchanged.
func TestAgentUsesCallerTx(t *testing.T) {
	setup := func(t *testing.T) *agentRig {
		r := newAgentRig(t)
		r.confirm(projA, "alpha")
		r.rec.sessions = []agent.SessionRecord{
			sessionRec(sess1, agent.KindEngineer, unitOwner(projA, unit1), agent.SessionIdle, box1),
			sessionRec(sess2, agent.KindEngineer, unitOwner(projA, unit2), agent.SessionEnded, box2),
		}
		r.rec.runs = []agent.RunRecord{{ID: run1, Session: sess1, Kind: agent.KindEngineer, Owner: unitOwner(projA, unit1), StartedAt: at(1)}}
		r.rec.questions = []agent.QuestionRecord{{ID: quest1, Run: run1, Session: sess1, TargetProject: projA, AskedAt: at(1)}}
		r.rec.changes = []agent.RunChange{
			{Stream: agent.ProjectStream(projA), Seq: 1, Kind: agent.ChangeOutcome, At: at(2), Run: run1, Session: sess1},
			{Stream: agent.ProjectStream(projA), Seq: 2, Kind: agent.ChangeQuestionAnswered, At: at(3), Question: quest1},
		}
		return r
	}
	read := func(r *agentRig) error {
		if _, err := r.source.Facts(r.ctx, r.tx, []ids.SandboxID{box2}); err != nil {
			return err
		}
		_, err := r.source.Unprocessed(r.ctx, r.tx, nil)
		return err
	}

	r := setup(t)
	if err := read(r); err != nil {
		t.Fatalf("read: %v", err)
	}
	var methods []string
	for _, c := range r.rec.calls {
		methods = append(methods, c.method)
		if c.tx != r.tx {
			t.Errorf("%s ran in tx %p, want the caller's %p", c.method, c.tx, r.tx)
		}
		if c.tenant != "tenant-a" {
			t.Errorf("%s ran in tenant %q, want tenant-a", c.method, c.tenant)
		}
	}
	if want := []string{"Sessions", "Sessions", "Runs", "RunChanges", "Session", "Question"}; !reflect.DeepEqual(methods, want) {
		t.Errorf("agent calls %q, want %q", methods, want)
	}
	for _, c := range r.ext.Calls() {
		if c.Tx != r.tx {
			t.Errorf("external %s ran in tx %p, want the caller's %p", c.Method, c.Tx, r.tx)
		}
	}

	for _, m := range []string{"Sessions", "Runs", "RunChanges", "Session", "Question"} {
		t.Run(m+" error unchanged", func(t *testing.T) {
			r := setup(t)
			boom := errors.New("agent failed")
			r.rec.fail = map[string]error{m: boom}
			if err := read(r); !errors.Is(err, boom) {
				t.Errorf("read: %v, want %v", err, boom)
			}
		})
	}
	t.Run("ListProjects error unchanged", func(t *testing.T) {
		r := setup(t)
		boom := errors.New("external failed")
		r.ext.FailAlways(externaltest.MethodListProjects, boom)
		if err := read(r); !errors.Is(err, boom) {
			t.Errorf("read: %v, want %v", err, boom)
		}
	})
}
