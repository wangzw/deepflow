package executor

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/internal/store/storefake"
	"github.com/wangzw/deepflow/internal/train/internal/store/storetest"
	"github.com/wangzw/deepflow/internal/train/port"
)

const testProject ids.ProjectID = "7f0c8e1a-6b3d-4d2e-9a51-0c9f3e2b1a40"

var (
	testStart = time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC)
	errBoom   = errors.New("injected failure")
)

// testEnv is an executor on a fresh database, in a tenant's context whose log goes to logs.
type testEnv struct {
	db    *gorm.DB
	repo  *storefake.FailingRepository
	exec  *Executor
	ctx   context.Context
	logs  *bytes.Buffer
	wakes int
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	env := &testEnv{db: storetest.Open(t), logs: &bytes.Buffer{}}
	s, err := store.New(store.Config{DB: env.db, Seq: changeseq.New()})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	env.repo = storefake.Failing(s)
	env.exec = &Executor{repo: env.repo, wake: func(context.Context, ids.ProjectID) { env.wakes++ }}
	env.ctx = tenanttest.Enter(t, log.WithLogger(t.Context(), slog.New(slog.NewJSONHandler(env.logs, nil))), "tenant-one")
	return env
}

// line returns a processing line whose target main holds nothing yet and whose next boarding entry and segment
// are 4 and 7.
func (env *testEnv) line(t *testing.T) *memLine {
	t.Helper()
	main := core.State{
		Branch: core.TargetBranch{Name: "main", RecordedTip: "c0"},
		Params: core.TrainParams{
			BasicCheckCommand: "make check", BuildCredentials: []string{"NPM_TOKEN"}, MaxSegments: 2,
		},
		NextSequence: 4,
		NextSegment:  7,
	}
	return newMemLine(env.repo, env.exec, testStart, map[string]core.State{"main": main})
}

func submit() core.Submit {
	return core.Submit{Unit: "unit-1", Approval: "approval-1", Commits: core.CommitRange{From: "c0", To: "c1"}, Location: "/loc"}
}

func deliver(t *testing.T, env *testEnv, line *memLine, in core.Input, finish func(context.Context, *gorm.DB) error) {
	t.Helper()
	if err := line.Deliver(env.ctx, testProject, "main", in, finish); err != nil {
		t.Fatalf("deliver %T: %v", in, err)
	}
}

func (env *testEnv) commit(t *testing.T, fn func(context.Context, *gorm.DB) error) {
	t.Helper()
	if err := env.repo.Transact(env.ctx, fn); err != nil {
		t.Fatalf("transaction: %v", err)
	}
}

// recordActions records actions as a decision on main that changed no state.
func (env *testEnv) recordActions(t *testing.T, actions []core.Action, now time.Time) {
	t.Helper()
	state := core.State{Branch: core.TargetBranch{Name: "main"}}
	env.commit(t, func(ctx context.Context, tx *gorm.DB) error {
		return env.exec.Record(ctx, tx, testProject, "main", &state, &state, actions, now)
	})
}

func (env *testEnv) records(t *testing.T) []store.ActionRecord {
	t.Helper()
	got, err := env.repo.Actions(env.ctx, nil, store.ActionFilter{Projects: []ids.ProjectID{testProject}})
	if err != nil {
		t.Fatalf("read the action records: %v", err)
	}
	return got
}

func (env *testEnv) record(t *testing.T, key ids.IdempotencyKey) store.ActionRecord {
	t.Helper()
	got, err := env.repo.Actions(env.ctx, nil, store.ActionFilter{Keys: []ids.IdempotencyKey{key}})
	if err != nil || len(got) != 1 {
		t.Fatalf("read action record %q: %d records, %v", key, len(got), err)
	}
	return got[0]
}

func keysOf(rs []store.ActionRecord) []string {
	keys := make([]string, len(rs))
	for i, r := range rs {
		keys[i] = string(r.Key)
	}
	return keys
}

// TestRecordInsertsRenewsAndSettles checks that Record inserts a new action, leaves an unfinished one emitted
// again alone, renews a finished one under a new Seq, keeping its attempts and first failure time when it ended in
// a failure, and leaves an unfinished one emitted with other content, logging it; and that a delivery finishes
// its record in the transaction of the decision it causes, so a rollback leaves the record unfinished.
func TestRecordInsertsRenewsAndSettles(t *testing.T) {
	env := newTestEnv(t)
	line := env.line(t)

	// A line first reads the tip of its target branch: the first round records the tip read tip/c0 ahead of the
	// fetch, and the read stays in flight, with its record, through the deliveries below.
	deliver(t, env, line, submit(), nil)
	fetch := env.record(t, "fetch/4/7")
	want := store.ActionRecord{
		Project: testProject, Key: "fetch/4/7", Seq: 2, Kind: train.ActionFetch, Target: "main", Entry: 4, Segment: 7,
		Payload: fetch.Payload, CreatedAt: testStart,
	}
	if !reflect.DeepEqual(fetch, want) {
		t.Errorf("recorded fetch %+v, want %+v", fetch, want)
	}
	if got := keysOf(env.records(t)); !slices.Equal(got, []string{"tip/main/c0", "fetch/4/7", "sweep/build/7"}) {
		t.Errorf("records after the submit %q, want the tip read, the fetch and the sweep of its build", got)
	}
	if env.wakes != 1 {
		t.Errorf("wakes after the submit: %d, want 1", env.wakes)
	}

	env.recordActions(t, []core.Action{line.action("fetch/4/7")}, testStart.Add(time.Minute))
	if again := env.record(t, "fetch/4/7"); !reflect.DeepEqual(again, fetch) || env.wakes != 1 {
		t.Errorf("fetch emitted again while unfinished: %+v, %d wakes; want it unchanged and no wake", again, env.wakes)
	}

	deliver(t, env, line, core.FetchDone{Key: "fetch/4/7", Tip: "c0"}, env.exec.finish(fetch, outcome{result: []byte(`{"tip":"c0"}`)}, testStart))
	done := env.record(t, "fetch/4/7")
	if !done.FinishedAt.Equal(testStart) || done.Attempts != 1 || string(done.Result) != `{"tip":"c0"}` {
		t.Errorf("delivered fetch: finished %v, %d attempts, result %s; want finished with its result", done.FinishedAt, done.Attempts, done.Result)
	}
	replay := env.record(t, "replay/4/7")
	if err := env.repo.Transact(env.ctx, env.exec.finish(fetch, outcome{}, testStart)); !errors.Is(err, errStale) {
		t.Errorf("finishing the finished fetch again: %v, want errStale", err)
	}

	env.repo.FailNext("AddAction", errBoom, 1)
	err := line.Deliver(env.ctx, testProject, "main", core.ReplayDone{Key: "replay/4/7", Tip: "t1"}, env.exec.finish(replay, outcome{}, testStart))
	if !errors.Is(err, errBoom) {
		t.Fatalf("delivery whose decision fails to record: %v, want the injected failure", err)
	}
	if got := env.record(t, "replay/4/7"); !reflect.DeepEqual(got, replay) || len(env.records(t)) != 4 || env.wakes != 2 {
		t.Errorf("after the rolled back delivery: replay %+v, %d records, %d wakes; want it unfinished as before", got, len(env.records(t)), env.wakes)
	}
	deliver(t, env, line, core.ReplayDone{Key: "replay/4/7", Tip: "t1"}, env.exec.finish(replay, outcome{}, testStart))
	deliver(t, env, line, core.CredentialsPresent{Key: "credentials/4/7"}, env.exec.finish(env.record(t, "credentials/4/7"), outcome{}, testStart))
	deliver(t, env, line, core.BasicCheckDone{Key: "basic_check/4/7"}, env.exec.finish(env.record(t, "basic_check/4/7"), outcome{}, testStart))
	deliver(t, env, line, core.PushDone{Key: "push/4/7", Branch: "train/main/7"}, env.exec.finish(env.record(t, "push/4/7"), outcome{}, testStart))
	deliver(t, env, line, nil, nil)
	deliver(t, env, line, core.CheckStartDone{Key: "check/7", Request: "req-1"}, env.exec.finish(env.record(t, "check/7"), outcome{}, testStart))

	conclude := env.record(t, "conclude/7")
	pending := core.CheckConcluded{Key: "conclude/7", Conclusion: core.ConclusionPending}
	deliver(t, env, line, pending, env.exec.finish(conclude, outcome{}, testStart))
	renewed := env.record(t, "conclude/7")
	if renewed.Seq <= conclude.Seq || !renewed.FinishedAt.IsZero() || renewed.Attempts != 0 {
		t.Errorf("conclusion read again after a success: %+v; want it renewed above Seq %d with no attempts", renewed, conclude.Seq)
	}

	unreachable := classify(port.ErrUnreachable)
	line.now = testStart.Add(time.Hour)
	deliver(t, env, line, pending, env.exec.finish(renewed, outcome{failure: &unreachable}, line.now))
	failedOnce := env.record(t, "conclude/7")
	checkFailures(t, "after one failure", failedOnce, renewed.Seq, 1, line.now, line.now.Add(5*time.Second))
	line.now = line.now.Add(time.Minute)
	deliver(t, env, line, pending, env.exec.finish(failedOnce, outcome{failure: &unreachable}, line.now))
	failedTwice := env.record(t, "conclude/7")
	checkFailures(t, "after two failures", failedTwice, failedOnce.Seq, 2, testStart.Add(time.Hour), line.now.Add(10*time.Second))
	deliver(t, env, line, pending, env.exec.finish(failedTwice, outcome{}, line.now))
	cleared := env.record(t, "conclude/7")
	if cleared.Attempts != 0 || !cleared.FirstFailedAt.IsZero() || cleared.BlockedClass != "" || !cleared.NextTryAt.IsZero() {
		t.Errorf("conclusion read again after a success following failures: %+v; want its failures cleared", cleared)
	}

	other := line.action("conclude/7").(core.ReadConclusion)
	other.Request = "req-other"
	env.recordActions(t, []core.Action{other}, line.now)
	if got := env.record(t, "conclude/7"); !reflect.DeepEqual(got, cleared) {
		t.Errorf("unfinished conclusion emitted with another request: %+v, want it unchanged", got)
	}
	if logs := env.logs.String(); !strings.Contains(logs, `"level":"ERROR"`) || !strings.Contains(logs, `"key":"conclude/7"`) {
		t.Errorf("log after an action emitted with other content: %s; want an error naming its key", logs)
	}
}

func checkFailures(t *testing.T, what string, r store.ActionRecord, above int64, attempts int, first, next time.Time) {
	t.Helper()
	if r.Seq <= above || !r.FinishedAt.IsZero() || r.Attempts != attempts || !r.FirstFailedAt.Equal(first) ||
		!r.NextTryAt.Equal(next) || r.BlockedClass != train.BlockedPlatformUnreadable {
		t.Errorf("conclusion read again %s: %+v; want it renewed above Seq %d with %d attempts, first failure at %v, "+
			"next try at %v and class %q", what, r, above, attempts, first, next, train.BlockedPlatformUnreadable)
	}
}

// TestRecordFirstDecisionOfTarget checks that the first decision on a target with no state yet, whose before is
// nil, records its actions with the entry and segment that after holds.
func TestRecordFirstDecisionOfTarget(t *testing.T) {
	env := newTestEnv(t)
	line := env.line(t)
	var check core.Action
	for _, in := range []core.Input{
		submit(),
		core.FetchDone{Key: "fetch/4/7", Tip: "c0"},
		core.ReplayDone{Key: "replay/4/7", Tip: "t1"},
		core.CredentialsPresent{Key: "credentials/4/7"},
		core.BasicCheckDone{Key: "basic_check/4/7"},
		core.PushDone{Key: "push/4/7", Branch: "train/main/7"},
		nil,
	} {
		deliver(t, env, line, in, nil)
		if a := line.action("check/7"); a != nil {
			check = a
		}
	}
	if check == nil {
		t.Fatal("no check of segment 7 was emitted")
	}
	after := line.state["main"]

	first := newTestEnv(t)
	first.commit(t, func(ctx context.Context, tx *gorm.DB) error {
		return first.exec.Record(ctx, tx, testProject, "main", nil, &after, []core.Action{check}, testStart)
	})
	if got := first.record(t, "check/7"); got.Entry != 4 || got.Segment != 7 {
		t.Errorf("check recorded by a target's first decision for entry %d, segment %d; want 4 and 7", got.Entry, got.Segment)
	}
}

// TestRecordTargetsAtOneTip checks that the observations of two target branches of the project at the same tip
// are both recorded, neither logged as differing from the other.
func TestRecordTargetsAtOneTip(t *testing.T) {
	env := newTestEnv(t)
	line := env.line(t)
	release := line.state["main"]
	release.Branch.Name = "release"
	line.state["release"] = release
	for _, target := range []string{"main", "release"} {
		if err := line.Deliver(env.ctx, testProject, target, nil, nil); err != nil {
			t.Fatalf("deliver to %s: %v", target, err)
		}
	}
	var observed []string
	for _, r := range env.records(t) {
		if r.Kind == train.ActionReadTip {
			observed = append(observed, r.Target)
		}
	}
	if slices.Sort(observed); !slices.Equal(observed, []string{"main", "release"}) {
		t.Errorf("targets of the recorded observations %v; want main and release", observed)
	}
	if logs := env.logs.String(); strings.Contains(logs, `"level":"ERROR"`) {
		t.Errorf("log after observing both targets: %s; want no error", logs)
	}
}

// TestObservationPaced checks that an observation emitted again under the key of a finished record is due the poll
// interval after that record finished, or when the back-off kept from its failures ends if that is later, and that
// an observation under a new key is due at once.
func TestObservationPaced(t *testing.T) {
	env := newTestEnv(t)
	line := env.line(t)
	interval := func(d time.Duration) {
		main := line.state["main"]
		main.Params.PollInterval = d
		line.state["main"] = main
	}
	interval(time.Minute)
	deliver(t, env, line, submit(), nil)
	first := env.record(t, "tip/main/c0")
	if !first.NextTryAt.IsZero() {
		t.Errorf("first observation due at %v, want at once", first.NextTryAt)
	}

	read := core.TipReadDone{Key: "tip/main/c0", Tip: "c0", Exists: true}
	deliver(t, env, line, read, env.exec.finish(first, outcome{}, line.now))
	paced := env.record(t, "tip/main/c0")
	if paced.Seq <= first.Seq || !paced.FinishedAt.IsZero() || !paced.NextTryAt.Equal(line.now.Add(time.Minute)) {
		t.Errorf("observation emitted again after a success: %+v; want it renewed, due a minute after the finish", paced)
	}

	// A failure's back-off of five seconds ends before the interval.
	unreachable := classify(port.ErrUnreachable)
	line.now = line.now.Add(time.Hour)
	deliver(t, env, line, read, env.exec.finish(paced, outcome{failure: &unreachable}, line.now))
	failed := env.record(t, "tip/main/c0")
	if failed.Seq <= paced.Seq || failed.Attempts != 1 || !failed.NextTryAt.Equal(line.now.Add(time.Minute)) {
		t.Errorf("observation emitted again after a failure: %+v; want it due a minute after the finish", failed)
	}

	// A second failure's back-off of ten seconds ends after the interval.
	interval(time.Second)
	line.now = line.now.Add(time.Hour)
	deliver(t, env, line, read, env.exec.finish(failed, outcome{failure: &unreachable}, line.now))
	backedOff := env.record(t, "tip/main/c0")
	if backedOff.Seq <= failed.Seq || backedOff.Attempts != 2 || !backedOff.NextTryAt.Equal(line.now.Add(10*time.Second)) {
		t.Errorf("observation emitted again after a second failure: %+v; want it due when the kept back-off ends", backedOff)
	}

	moved := core.TipReadDone{Key: "tip/main/c0", Tip: "c9", Exists: true, Commits: []core.CommitOnBranch{{Commit: "c0", On: true}}}
	deliver(t, env, line, moved, env.exec.finish(backedOff, outcome{}, line.now))
	if next := env.record(t, "tip/main/c9"); !next.NextTryAt.IsZero() {
		t.Errorf("observation against the moved tip due at %v, want at once", next.NextTryAt)
	}
}

type derivedRef struct {
	key     string
	kind    train.ActionKind
	entry   int64
	segment int64
	payload any
}

// recordKinds gives the kind of the record of an action of each key form the core writes, but cleanup, whose
// action splits into a close and a delete record.
var recordKinds = map[string]train.ActionKind{
	"fetch": train.ActionFetch, "replay": train.ActionReplay, "credentials": train.ActionCheckCredentials,
	"basic_check": train.ActionBasicCheck, "base_check": train.ActionBasicCheck, "push": train.ActionPush,
	"check": train.ActionStartCheck, "conclude": train.ActionReadConclusion, "retry": train.ActionRetryCheck,
	"ff": train.ActionFastForward, "tip": train.ActionReadTip, "restore": train.ActionRestore,
	"contains": train.ActionCheckContains, "yield_resume": train.ActionResumeSandbox,
	"yield_credentials": train.ActionCheckCredentials, "cancel": train.ActionCancelCheck,
	"retry-tip": train.ActionRetryTipCheck, "page": train.ActionCheckLanded,
}

// recordWalk delivers inputs on a line and checks the records of the actions each delivery emits: one under each
// action's key, or the close and delete records of a cleanup, of the kind of its key form, with the entry and
// segment that forms gives for its key form, or else want. It notes the key form of each action.
type recordWalk struct {
	t     *testing.T
	env   *testEnv
	line  *memLine
	want  [2]int64
	forms map[string][2]int64
	seen  map[string]bool
}

func (w *recordWalk) deliver(in core.Input) {
	w.t.Helper()
	deliver(w.t, w.env, w.line, in, nil)
	for _, a := range w.line.emitted {
		form, _, _ := strings.Cut(string(a.Key()), "/")
		w.seen[form] = true
		want, ok := w.forms[form]
		if !ok {
			want = w.want
		}
		key := ids.IdempotencyKey(a.Key())
		kinds := map[ids.IdempotencyKey]train.ActionKind{key: recordKinds[form]}
		if c, ok := a.(core.Cleanup); ok {
			kinds = map[ids.IdempotencyKey]train.ActionKind{}
			if c.CheckRequest != "" {
				kinds[key+"/close"] = train.ActionCloseCheckRequest
			}
			if c.Branch != "" {
				kinds[key+"/delete"] = train.ActionDeleteBranch
			}
		}
		for k, kind := range kinds {
			if r := w.env.record(w.t, k); r.Kind != kind || r.Entry != want[0] || r.Segment != want[1] {
				w.t.Errorf("record of %T under %q: %q of entry %d, segment %d; want %q of entry %d, segment %d",
					a, k, r.Kind, r.Entry, r.Segment, kind, want[0], want[1])
			}
		}
	}
}

// TestRecordCoversKeyForms checks that Record writes a record of its kind and subject for an action of every form
// of core.ActionKeyForms, each emitted on a line as the core decides.
func TestRecordCoversKeyForms(t *testing.T) {
	seen := map[string]bool{}
	start := func(t *testing.T) *recordWalk {
		env := newTestEnv(t)
		line := env.line(t)
		main := line.state["main"]
		main.Params.MaxCheckRetries, main.Params.MaxStepFailures = 1, 3
		line.state["main"] = main
		// A tip read, a retry of the tip's checks and a page of the rollback walk concern the target branch alone, no
		// boarding entry or segment.
		w := &recordWalk{
			t: t, env: env, line: line, want: [2]int64{4, 7}, forms: map[string][2]int64{"tip": {}, "retry-tip": {}, "page": {}},
			seen: seen,
		}
		w.deliver(submit())
		return w
	}
	atBasicCheck := func(w *recordWalk) {
		w.deliver(core.FetchDone{Key: "fetch/4/7", Tip: "c0"})
		w.deliver(core.ReplayDone{Key: "replay/4/7", Tip: "t1", ChangedFiles: []string{"a.go"}})
		w.deliver(core.CredentialsPresent{Key: "credentials/4/7"})
	}
	pushed := func(w *recordWalk) {
		atBasicCheck(w)
		w.deliver(core.BasicCheckDone{Key: "basic_check/4/7"})
		w.deliver(core.PushDone{Key: "push/4/7", Branch: "train/7"})
	}
	checking := func(w *recordWalk) {
		pushed(w)
		w.deliver(nil)
		w.deliver(core.CheckStartDone{Key: "check/7", Request: "req-1"})
	}

	t.Run("landing with an unknown outcome", func(t *testing.T) {
		w := start(t)
		checking(w)
		w.deliver(core.CheckConcluded{Key: "conclude/7", Conclusion: core.ConclusionPassed})
		// The observation of the target branch in flight since the first delivery learns the outcome, so the unknown
		// outcome issues no read.
		w.deliver(core.FastForwardDone{Key: "ff/7", Outcome: core.FastForwardUnknown})
		if main := w.line.state["main"]; len(w.line.emitted) != 0 || main.Branch.TipRead != "tip/main/c0" {
			t.Fatalf("emitted %+v, observation in flight %q", w.line.emitted, main.Branch.TipRead)
		}
		// The observation finds the target branch at the segment's tip, which settles the landing as a success: the
		// segment lands, its check request and branch are cleaned up, and the answered observation is replaced by one
		// issued against the new recorded tip.
		w.deliver(core.TipReadDone{Key: "tip/main/c0", Tip: "t1", Exists: true})
		main := w.line.state["main"]
		if !slices.ContainsFunc(main.Segments, func(g core.Segment) bool { return g.ID == 7 && g.Status == core.SegmentLanded }) ||
			main.Branch.RecordedTip != "t1" || main.Branch.TipRead != "tip/main/t1" {
			t.Fatalf("state %+v, want segment 7 landed at t1 and a tip read issued against t1", main)
		}
		if len(w.line.emitted) != 2 || w.line.action("cleanup/train/7/req-1") == nil || w.line.action("tip/main/t1") == nil {
			t.Fatalf("emitted %+v, want the cleanup of segment 7 and the tip read", w.line.emitted)
		}
	})
	t.Run("retry of the tip's checks after an infrastructure failure", func(t *testing.T) {
		w := start(t)
		w.deliver(core.TipReadDone{
			Key: "tip/main/c0", Tip: "c0", Exists: true, TipFailures: []core.CheckFailure{{Check: "unit", Class: core.FailureTimeout}},
		})
		if w.line.action("retry-tip/main/c0/1") == nil {
			t.Fatalf("emitted %+v, want a retry of the checks of c0", w.line.emitted)
		}
	})
	t.Run("page of the rollback walk", func(t *testing.T) {
		w := start(t)
		// The target branch moved to x1, which does not contain the recorded tip c0.
		w.deliver(core.TipReadDone{Key: "tip/main/c0", Tip: "x1", Exists: true, Commits: []core.CommitOnBranch{{Commit: "c0"}}})
		if !slices.ContainsFunc(w.line.emitted, func(a core.Action) bool { _, ok := a.(core.CheckLandedPage); return ok }) {
			t.Fatalf("emitted %+v, want a page of the rollback walk", w.line.emitted)
		}
	})
	t.Run("retry after an infrastructure failure", func(t *testing.T) {
		w := start(t)
		checking(w)
		w.deliver(core.CheckFailed{
			Key: "conclude/7", Failures: []core.CheckFailure{{Check: "unit", Class: core.FailureTimeout, Retryable: true}},
		})
	})
	t.Run("alight while checking", func(t *testing.T) {
		w := start(t)
		checking(w)
		w.deliver(core.Alight{Unit: "unit-1"})
	})
	t.Run("check on the base after a restore", func(t *testing.T) {
		w := start(t)
		atBasicCheck(w)
		w.deliver(core.BasicCheckFailed{Key: "basic_check/4/7", Output: "FAIL", NotSwitchedBack: true})
		w.deliver(core.RestoreDone{Key: "restore/4/7", Restored: true})
	})
	t.Run("rebuild whose replay changed nothing", func(t *testing.T) {
		w := start(t)
		checking(w)
		w.deliver(core.CheckFailed{
			Key: "conclude/7", Failures: []core.CheckFailure{{Check: "unit", Files: []string{"a.go"}}}, ChangedFiles: []string{"a.go"},
		})
		reports := w.line.state["main"].Reports
		if len(reports) != 1 {
			t.Fatalf("reports %+v, want one", reports)
		}
		w.want, w.forms["cleanup"] = [2]int64{4, 8}, [2]int64{4, 7}
		w.deliver(core.RebuildAnswer{Report: reports[0].Number})
		w.deliver(core.FetchDone{Key: "fetch/4/8", Tip: "c0"})
		w.deliver(core.NoChange{Key: "replay/4/8"})
	})
	t.Run("preparing to yield to a priority entry", func(t *testing.T) {
		w := start(t)
		pushed(w)
		w.deliver(core.Hold{Unit: "unit-1"})
		w.want = [2]int64{5, 0}
		w.deliver(core.Submit{
			Unit: "unit-2", Approval: "approval-2", Priority: core.PriorityHigh, Commits: core.CommitRange{From: "c0", To: "c2"},
			Location: "/loc-2",
		})
	})

	forms := core.ActionKeyForms()
	for _, form := range forms {
		if !seen[form] {
			t.Errorf("no action of key form %q was recorded; teach the codec, ActionSubject and this test", form)
		}
	}
	for form := range seen {
		if !slices.Contains(forms, form) {
			t.Errorf("an action of key form %q was emitted; list it in core.ActionKeyForms and recordKinds", form)
		}
	}
}

// TestDerivedRefActions checks the ref actions derived from the states before and after a decision: holding a new
// or changed fixed segment, dropping the build ref of an ended segment and the fixed ref of an ended entry, and
// sweeping when a build starts; none when nothing of these changed; and none under a key form the core writes.
func TestDerivedRefActions(t *testing.T) {
	base := core.State{
		Entries: []core.BoardingEntry{
			{Sequence: 4, Status: core.EntryOnTrain},
			{Sequence: 5, Status: core.EntryBuilding, Build: &core.Build{Segment: 8, Step: core.StepFetch}},
			{Sequence: 6, Status: core.EntryAwaitingAnswer, Fix: &core.FixedSegment{Base: "b1", Tip: "f1"}},
		},
		Segments: []core.Segment{{ID: 7, Entry: 4, Status: core.SegmentPassed}, {ID: 3, Entry: 2, Status: core.SegmentVoided}},
	}
	cases := []struct {
		name   string
		before *core.State
		change func(s *core.State)
		want   []derivedRef
	}{
		{"nothing changed", &base, func(*core.State) {}, nil},
		{
			"new fixed segment", &base, func(s *core.State) { s.Entries[0].Fix = &core.FixedSegment{Tip: "f9"} },
			[]derivedRef{{"hold/4/f9", train.ActionHoldRef, 4, 0, holdPayload{Entry: 4, Commit: "f9"}}},
		},
		{
			"changed fixed segment", &base, func(s *core.State) { s.Entries[2].Fix = &core.FixedSegment{Base: "b1", Tip: "f2"} },
			[]derivedRef{{"hold/6/f2", train.ActionHoldRef, 6, 0, holdPayload{Entry: 6, Commit: "f2"}}},
		},
		{"same fixed tip on another base", &base, func(s *core.State) { s.Entries[2].Fix = &core.FixedSegment{Base: "b2", Tip: "f1"} }, nil},
		{
			"segment landed", &base, func(s *core.State) { s.Segments[0].Status = core.SegmentLanded },
			[]derivedRef{{"drop/build/7", train.ActionDropRefs, 4, 7, refsPayload{Build: 7}}},
		},
		{
			"segment voided", &base, func(s *core.State) { s.Segments[0].Status = core.SegmentVoided },
			[]derivedRef{{"drop/build/7", train.ActionDropRefs, 4, 7, refsPayload{Build: 7}}},
		},
		{
			"entry with a fixed segment ended", &base, func(s *core.State) { s.Entries[2].Status = core.EntryAlighted },
			[]derivedRef{{"drop/fixed/6", train.ActionDropRefs, 6, 0, refsPayload{Entry: 6}}},
		},
		{"entry without a fixed segment ended", &base, func(s *core.State) { s.Entries[0].Status = core.EntryLanded }, nil},
		{
			"build started", &base, func(s *core.State) { s.Entries[2].Build = &core.Build{Segment: 9} },
			[]derivedRef{{"sweep/build/9", train.ActionSweepRefs, 6, 9, refsPayload{Build: 9}}},
		},
		{"build moved on", &base, func(s *core.State) { s.Entries[1].Build.Step = core.StepReplay }, nil},
		{"first decision of a target", nil, func(s *core.State) {
			*s = core.State{Entries: []core.BoardingEntry{{Sequence: 1, Status: core.EntryBuilding, Build: &core.Build{Segment: 1}}}}
		}, []derivedRef{{"sweep/build/1", train.ActionSweepRefs, 1, 1, refsPayload{Build: 1}}}},
	}
	for _, c := range cases {
		after := base.Clone()
		c.change(&after)
		specs, err := refActions(c.before, &after)
		if err != nil || len(specs) != len(c.want) {
			t.Errorf("%s: %d ref actions, %v; want %d", c.name, len(specs), err, len(c.want))
			continue
		}
		for i, s := range specs {
			w := c.want[i]
			if string(s.key) != w.key || s.kind != w.kind || s.entry != w.entry || s.segment != w.segment {
				t.Errorf("%s: ref action %q %q of entry %d segment %d, want %q %q of %d and %d",
					c.name, s.key, s.kind, s.entry, s.segment, w.key, w.kind, w.entry, w.segment)
			}
			checkPayload(t, s.payload, w.payload)
			form, _, _ := strings.Cut(string(s.key), "/")
			if slices.Contains(core.ActionKeyForms(), form) {
				t.Errorf("%s: ref action key %q uses a form the core writes", c.name, s.key)
			}
		}
	}
}

// TestIdempotencyKeys checks that a command's key differs across tries and renewals and is the same when read back
// after a restart, that a platform key stays across tries and changes only when a retry was not applied, and that
// both keys fit an idempotency key.
func TestIdempotencyKeys(t *testing.T) {
	env := newTestEnv(t)
	line := env.line(t)
	deliver(t, env, line, submit(), nil)
	first := env.record(t, "fetch/4/7")

	restarted, err := store.New(store.Config{DB: env.db, Seq: changeseq.New()})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	reread, err := restarted.Actions(env.ctx, nil, store.ActionFilter{Keys: []ids.IdempotencyKey{"fetch/4/7"}})
	if err != nil || len(reread) != 1 || execKey(reread[0]) != execKey(first) || platformKey(reread[0]) != platformKey(first) {
		t.Errorf("keys read back after a restart: %v, %v; want those before it", reread, err)
	}

	unreachable := classify(port.ErrUnreachable)
	var retried, reissued store.ActionRecord
	env.commit(t, func(ctx context.Context, tx *gorm.DB) (err error) {
		retried, err = env.repo.UpdateAction(ctx, tx, outcome{failure: &unreachable}.tried(first, testStart))
		return err
	})
	if execKey(retried) == execKey(first) || platformKey(retried) != platformKey(first) {
		t.Errorf("keys of a second try %q, %q; want a new command key and the platform key %q",
			execKey(retried), platformKey(retried), platformKey(first))
	}
	env.commit(t, func(ctx context.Context, tx *gorm.DB) (err error) {
		reissued, err = env.exec.reissue(ctx, tx, retried, testStart.Add(time.Minute))
		return err
	})
	if reissued.Seq <= retried.Seq || !reissued.FinishedAt.IsZero() || !reissued.NextTryAt.IsZero() ||
		reissued.Attempts != retried.Attempts || !reissued.FirstFailedAt.Equal(retried.FirstFailedAt) {
		t.Errorf("record reissued after a retry not applied: %+v; want it renewed and due, its failures kept", reissued)
	}
	keys := []ids.IdempotencyKey{execKey(first), execKey(retried), execKey(reissued)}
	if platformKey(reissued) == platformKey(first) || len(slices.Compact(slices.Clone(keys))) != 3 {
		t.Errorf("keys after the reissue: platform %q, commands %q; want all new", platformKey(reissued), keys)
	}

	longest := store.ActionRecord{Project: testProject, Seq: math.MaxInt64, Attempts: math.MaxInt}
	for _, k := range []ids.IdempotencyKey{execKey(longest), platformKey(longest)} {
		if _, err := ids.ParseKey(string(k)); err != nil {
			t.Errorf("key %q: %v", k, err)
		}
	}
}

// TestReissueRefusesStaleRecord checks that reissuing a record renewed since under another Seq, or finished since,
// returns errStale and changes nothing.
func TestReissueRefusesStaleRecord(t *testing.T) {
	env := newTestEnv(t)
	deliver(t, env, env.line(t), submit(), nil)
	reissue := func(r store.ActionRecord) error {
		return env.repo.Transact(env.ctx, func(ctx context.Context, tx *gorm.DB) error {
			_, err := env.exec.reissue(ctx, tx, r, testStart)
			return err
		})
	}
	first := env.record(t, "fetch/4/7")
	if err := reissue(first); err != nil {
		t.Fatalf("reissue: %v", err)
	}
	renewed := env.record(t, "fetch/4/7")
	if err := reissue(first); !errors.Is(err, errStale) {
		t.Errorf("reissue of a record renewed since: %v, want errStale", err)
	}
	if got := env.record(t, "fetch/4/7"); !reflect.DeepEqual(got, renewed) {
		t.Errorf("record after reissuing its earlier Seq: %+v, want it unchanged %+v", got, renewed)
	}
	env.commit(t, env.exec.finish(renewed, outcome{}, testStart))
	finished := env.record(t, "fetch/4/7")
	if err := reissue(renewed); !errors.Is(err, errStale) {
		t.Errorf("reissue of a record finished since: %v, want errStale", err)
	}
	if got := env.record(t, "fetch/4/7"); !reflect.DeepEqual(got, finished) {
		t.Errorf("finished record after a reissue: %+v, want it unchanged %+v", got, finished)
	}
}
