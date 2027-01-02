package executor

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

const outcomeProject = ids.ProjectID("0190a0b2-0000-7000-8000-0000000000c1")

var (
	outcomeNow     = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	outcomeBackoff = backoff{min: 10 * time.Second, max: 10 * time.Minute}
	outcomeWaits   = []core.ActionStatus{
		core.StatusNoSandboxPlace, core.StatusSandboxBackendUnreachable,
		core.StatusCredentialsMissing, core.StatusStartUnknown,
	}
)

// outcomeRecord is a just recorded action of kind in outcomeProject.
func outcomeRecord(kind core.ActionKind) store.Action {
	obj := store.Object{Kind: string(kind.Props().Object)}
	if k := kind.Props().Object; k != core.ObjectProject && k != core.ObjectService {
		obj.ID = "obj-1"
	}
	return store.Action{
		Key: "act-1", Seq: 1, Project: outcomeProject, Kind: string(kind), Object: obj,
		Status: "pending", RecordedAt: outcomeNow.Add(-time.Hour),
	}
}

func outcomeOf(s core.ActionStatus, detail string) core.ActionOutcome {
	return core.ActionOutcome{Status: s, Detail: detail}
}

// outcomeApply applies each outcome in turn at outcomeNow with limit and
// returns the record and the last recorded outcome.
func outcomeApply(r store.Action, limit int, outs ...core.ActionOutcome) (store.Action, core.ActionOutcome) {
	var rec core.ActionOutcome
	for _, o := range outs {
		r, rec = applyOutcome(r, o, outcomeNow, limit, outcomeBackoff)
	}
	return r, rec
}

type outcomeCounts struct{ tries, failures, counted int }

func countsOf(r store.Action) outcomeCounts { return outcomeCounts{r.Tries, r.Failures, r.Counted} }

// TestApplyCountedAndUncounted checks that a failure adds to Failures, and to
// Counted only when it is counted, and that each gives a new execution key
// except one that started nothing, which keeps the key and still counts.
func TestApplyCountedAndUncounted(t *testing.T) {
	r := outcomeRecord(core.ActionStartEngineer)
	key := ExecKey(r.Key, r.StartedFailures)
	keys := map[ids.IdempotencyKey]bool{key: true}
	seq := []struct {
		out  core.ActionOutcome
		want outcomeCounts
	}{
		{outcomeOf(core.StatusFailed, "boom"), outcomeCounts{1, 1, 1}},
		{core.ActionOutcome{Status: core.StatusFailed, Detail: "lost", Uncounted: true}, outcomeCounts{2, 2, 1}},
		{core.ActionOutcome{Status: core.StatusFailed, Detail: "read failed", NothingStarted: true}, outcomeCounts{3, 3, 2}},
		{outcomeOf(core.StatusFailed, "boom"), outcomeCounts{4, 4, 3}},
	}
	for i, s := range seq {
		var rec core.ActionOutcome
		r, rec = applyOutcome(r, s.out, outcomeNow, 5, outcomeBackoff)
		if got := countsOf(r); got != s.want {
			t.Errorf("outcome %d: counts %+v, want %+v", i+1, got, s.want)
		}
		if r.Status != string(core.StatusFailed) || rec.Status != core.StatusFailed || rec.Uncounted != s.out.Uncounted {
			t.Errorf("outcome %d: status %q, recorded %+v, want failed as returned", i+1, r.Status, rec)
		}
		k := ExecKey(r.Key, r.StartedFailures)
		switch {
		case s.out.NothingStarted && k != key:
			t.Errorf("outcome %d: execution key %q, want %q kept", i+1, k, key)
		case !s.out.NothingStarted && keys[k]:
			t.Errorf("outcome %d: execution key %q seen before", i+1, k)
		}
		key, keys[k] = k, true
	}
}

// TestApplyRetryLimit checks that the counted failure taking Counted over the
// limit is recorded as retry-limit, for limits 0 and 2, uncounted failures
// not counting toward it.
func TestApplyRetryLimit(t *testing.T) {
	fail := outcomeOf(core.StatusFailed, "boom")
	uncounted := core.ActionOutcome{Status: core.StatusFailed, Detail: "lost", Uncounted: true}

	r, rec := outcomeApply(outcomeRecord(core.ActionStartEngineer), 0, fail)
	if rec.Status != core.StatusRetryLimit || r.Status != string(core.StatusRetryLimit) || countsOf(r) != (outcomeCounts{1, 1, 1}) {
		t.Errorf("limit 0, first failure: status %q, recorded %q, counts %+v; want retry-limit, {1 1 1}", r.Status, rec.Status, countsOf(r))
	}

	r = outcomeRecord(core.ActionStartEngineer)
	for i, o := range []core.ActionOutcome{fail, uncounted, fail} {
		r, rec = outcomeApply(r, 2, o)
		if rec.Status != core.StatusFailed {
			t.Errorf("limit 2, outcome %d: recorded %q, want failed", i+1, rec.Status)
		}
	}
	r, rec = outcomeApply(r, 2, fail)
	if rec.Status != core.StatusRetryLimit || rec.Uncounted || rec.Detail != "boom" || r.Status != string(core.StatusRetryLimit) {
		t.Errorf("limit 2, third counted failure: record %q, recorded %+v; want retry-limit with the detail", r.Status, rec)
	}
	if countsOf(r) != (outcomeCounts{4, 4, 3}) || r.NextTryAt != nil || r.FinishedAt != nil {
		t.Errorf("limit 2 reached: counts %+v, next %v, finished %v; want {4 4 3}, no next, not finished", countsOf(r), r.NextTryAt, r.FinishedAt)
	}
}

// TestApplyWaitsKeepGeneration checks that each wait counts as a try and
// leaves Failures and Counted, so the execution key is unchanged.
func TestApplyWaitsKeepGeneration(t *testing.T) {
	base, _ := outcomeApply(outcomeRecord(core.ActionStartEngineer), 5,
		outcomeOf(core.StatusFailed, "boom"), core.ActionOutcome{Status: core.StatusFailed, Uncounted: true})
	for _, s := range outcomeWaits {
		r, rec := outcomeApply(base, 5, outcomeOf(s, "waiting"))
		if got := countsOf(r); got != (outcomeCounts{3, 2, 1}) {
			t.Errorf("%s: counts %+v, want {3 2 1}", s, got)
		}
		if r.Status != string(s) || rec.Status != s || r.NextTryAt == nil {
			t.Errorf("%s: status %q, recorded %q, next %v; want the wait, a next try", s, r.Status, rec.Status, r.NextTryAt)
		}
		if a, b := ExecKey(base.Key, base.StartedFailures), ExecKey(r.Key, r.StartedFailures); a != b {
			t.Errorf("%s: execution key %q became %q", s, a, b)
		}
	}
}

// TestApplyBackoffAndRetryAt checks that the next try doubles from RetryMin
// up to RetryMax with the tries, and follows the provider's RetryAt only when
// it is after now.
func TestApplyBackoffAndRetryAt(t *testing.T) {
	r := outcomeRecord(core.ActionStartEngineer)
	for i, want := range []time.Duration{
		10 * time.Second, 20 * time.Second, 40 * time.Second, 80 * time.Second,
		160 * time.Second, 320 * time.Second, 10 * time.Minute, 10 * time.Minute,
	} {
		r, _ = outcomeApply(r, 100, outcomeOf(core.StatusFailed, "boom"))
		if r.NextTryAt == nil || !r.NextTryAt.Equal(outcomeNow.Add(want)) {
			t.Errorf("try %d: next %v, want now+%v", i+1, r.NextTryAt, want)
		}
	}
	many := outcomeRecord(core.ActionStartEngineer)
	many.Tries = 200
	if r, _ := outcomeApply(many, 1000, outcomeOf(core.StatusNoSandboxPlace, "")); r.NextTryAt == nil || !r.NextTryAt.Equal(outcomeNow.Add(10*time.Minute)) {
		t.Errorf("try 201: next %v, want now+10m", r.NextTryAt)
	}
	for _, c := range []struct {
		name    string
		retryAt time.Time
		want    time.Time
	}{
		{"after now", outcomeNow.Add(time.Hour), outcomeNow.Add(time.Hour)},
		{"at now", outcomeNow, outcomeNow.Add(10 * time.Second)},
		{"before now", outcomeNow.Add(-time.Minute), outcomeNow.Add(10 * time.Second)},
	} {
		for _, s := range []core.ActionStatus{core.StatusFailed, core.StatusSandboxBackendUnreachable} {
			o := core.ActionOutcome{Status: s, Detail: "limited", RetryAt: c.retryAt}
			r, _ := outcomeApply(outcomeRecord(core.ActionOpenUnitIssue), 5, o)
			if r.NextTryAt == nil || !r.NextTryAt.Equal(c.want) {
				t.Errorf("%s, RetryAt %s: next %v, want %v", s, c.name, r.NextTryAt, c.want)
			}
		}
	}
}

// TestApplyFirstFailureAndCause checks that the first outcome that is
// neither done nor not-executed sets FirstFailureAt, later ones keep it, and
// the latest outcome gives Cause, LastError and Result.
func TestApplyFirstFailureAndCause(t *testing.T) {
	for _, s := range []core.ActionStatus{core.StatusDone, core.StatusNotExecuted} {
		if r, _ := outcomeApply(outcomeRecord(core.ActionStartEngineer), 5, outcomeOf(s, "")); r.FirstFailureAt != nil {
			t.Errorf("%s first: first failure %v, want none", s, r.FirstFailureAt)
		}
	}
	if r, _ := outcomeApply(outcomeRecord(core.ActionStartEngineer), 0, outcomeOf(core.StatusFailed, "boom")); r.FirstFailureAt == nil || !r.FirstFailureAt.Equal(outcomeNow) {
		t.Errorf("retry-limit first: first failure %v, want now", r.FirstFailureAt)
	}

	r := outcomeRecord(core.ActionStartEngineer)
	t1, t2, t3 := outcomeNow, outcomeNow.Add(time.Minute), outcomeNow.Add(2*time.Minute)
	r, _ = applyOutcome(r, core.ActionOutcome{Status: core.StatusNoSandboxPlace, Cause: "sandbox-capacity"}, t1, 5, outcomeBackoff)
	r, _ = applyOutcome(r, core.ActionOutcome{Status: core.StatusFailed, Detail: "exit 3", Cause: "cause-a", Data: json.RawMessage(`{"n":1}`)}, t2, 5, outcomeBackoff)
	if r.FirstFailureAt == nil || !r.FirstFailureAt.Equal(t1) || r.Cause != "cause-a" || r.LastError != "exit 3" || string(r.Result) != `{"n":1}` {
		t.Errorf("after a wait and a failure: first %v, cause %q, last error %q, result %s; want %v, cause-a, exit 3, {\"n\":1}",
			r.FirstFailureAt, r.Cause, r.LastError, r.Result, t1)
	}
	r, _ = applyOutcome(r, core.ActionOutcome{Status: core.StatusDone, Data: json.RawMessage(`"ok"`)}, t3, 5, outcomeBackoff)
	if r.FirstFailureAt == nil || !r.FirstFailureAt.Equal(t1) || r.Cause != "" || r.LastError != "" || string(r.Result) != `"ok"` {
		t.Errorf("after done: first %v, cause %q, last error %q, result %s; want %v kept and the done outcome's fields",
			r.FirstFailureAt, r.Cause, r.LastError, r.Result, t1)
	}
}

// TestApplyFinishes checks that done, not-executed and retry-limit end
// automatic execution, clearing NextTryAt without setting FinishedAt, that
// the other statuses leave the action to run again, and that every outcome
// clears StartedAt.
func TestApplyFinishes(t *testing.T) {
	started, next := outcomeNow.Add(-time.Minute), outcomeNow.Add(-2*time.Minute)
	for _, s := range core.ActionStatus("").Values() {
		returned, limit := s, 5
		if s == core.StatusRetryLimit {
			returned, limit = core.StatusFailed, 0
		}
		r := outcomeRecord(core.ActionStartEngineer)
		r.StartedAt, r.NextTryAt = &started, &next
		r, rec := outcomeApply(r, limit, outcomeOf(returned, "x"))
		ends := s == core.StatusDone || s == core.StatusNotExecuted || s == core.StatusRetryLimit
		if endsExecution(s) != ends {
			t.Errorf("endsExecution(%s) = %v, want %v", s, !ends, ends)
		}
		switch {
		case rec.Status != s || r.Status != string(s):
			t.Errorf("%s: record %q, recorded %q", s, r.Status, rec.Status)
		case r.StartedAt != nil || r.FinishedAt != nil:
			t.Errorf("%s: started %v, finished %v; want neither", s, r.StartedAt, r.FinishedAt)
		case ends && r.NextTryAt != nil:
			t.Errorf("%s: next %v, want none", s, r.NextTryAt)
		case !ends && (r.NextTryAt == nil || !r.NextTryAt.After(outcomeNow)):
			t.Errorf("%s: next %v, want after now", s, r.NextTryAt)
		}
	}
}

// TestLastErrorOneLine checks that the recorded error is the detail on one
// line, at most 512 bytes, cut at a character boundary.
func TestLastErrorOneLine(t *testing.T) {
	long := strings.Repeat("x", 600)
	wide := strings.Repeat("错", 200)
	for _, c := range []struct{ detail, want string }{
		{"", ""},
		{"a\nb\r\nc\rd", "a b c d"},
		{long, long[:512]},
		{wide, wide[:510]},
		{"x" + wide, "x" + wide[:510]},
	} {
		got := lastError(c.detail)
		if got != c.want || len(got) > 512 || !utf8.ValidString(got) {
			t.Errorf("lastError(%.20q) = %.20q (%d bytes), want %.20q (%d bytes)", c.detail, got, len(got), c.want, len(c.want))
		}
	}
	if r, _ := outcomeApply(outcomeRecord(core.ActionStartEngineer), 5, outcomeOf(core.StatusFailed, "line 1\nline 2")); r.LastError != "line 1 line 2" {
		t.Errorf("recorded last error %q, want %q", r.LastError, "line 1 line 2")
	}
}

// TestOutcomeContract checks that a handler's error, a status or field the
// contract refuses, a panic and a missing handler each become a counted
// failure with a fixed detail naming the class and nothing of the handler's
// text, and that outcomes within the contract pass unchanged.
func TestOutcomeContract(t *testing.T) {
	secret := "open /home/someone/secret/handler.go: permission denied"
	handlerErr := errors.New(secret)
	in := func(s core.ActionStatus) core.ActionOutcome { return core.ActionOutcome{Status: s, Detail: secret} }
	withUncounted := func(o core.ActionOutcome) core.ActionOutcome { o.Uncounted = true; return o }
	withNothingStarted := func(o core.ActionOutcome) core.ActionOutcome { o.NothingStarted = true; return o }
	withData := func(o core.ActionOutcome, d string) core.ActionOutcome { o.Data = json.RawMessage(d); return o }
	withCause := func(o core.ActionOutcome, c string) core.ActionOutcome { o.Cause = c; return o }

	type defect struct {
		name  string
		got   core.ActionOutcome
		class string
	}
	var defects []defect
	for _, c := range []struct {
		name string
		kind core.ActionKind
		out  core.ActionOutcome
		err  error
		want string
	}{
		{"error", core.ActionStartEngineer, in(core.StatusDone), handlerErr, defectHandlerError},
		{"error with failure", core.ActionStartEngineer, in(core.StatusFailed), handlerErr, defectHandlerError},
		{"retry-limit", core.ActionStartEngineer, in(core.StatusRetryLimit), nil, defectInvalidOutcome},
		{"not-executed", core.ActionStartEngineer, in(core.StatusNotExecuted), nil, defectInvalidOutcome},
		{"unknown status", core.ActionStartEngineer, in("exploded"), nil, defectInvalidOutcome},
		{"uncounted done", core.ActionStartEngineer, withUncounted(in(core.StatusDone)), nil, defectInvalidOutcome},
		{"uncounted wait", core.ActionStartEngineer, withUncounted(in(core.StatusNoSandboxPlace)), nil, defectInvalidOutcome},
		{"uncounted without cause rule", core.ActionHoldOnTrain, withUncounted(in(core.StatusFailed)), nil, defectInvalidOutcome},
		{"nothing started done", core.ActionStartEngineer, withNothingStarted(in(core.StatusDone)), nil, defectInvalidOutcome},
		{"nothing started wait", core.ActionStartEngineer, withNothingStarted(in(core.StatusStartUnknown)), nil, defectInvalidOutcome},
		{"data not JSON", core.ActionStartEngineer, withData(in(core.StatusDone), `{"path": "/home/someone`), nil, defectInvalidOutcome},
		{"cause not key", core.ActionStartEngineer, withCause(in(core.StatusFailed), "bad cause /home/someone"), nil, defectInvalidOutcome},
	} {
		got, class := checkOutcome(c.kind, c.out, c.err)
		if class != c.want {
			t.Errorf("%s: class %q, want %q", c.name, class, c.want)
		}
		defects = append(defects, defect{c.name, got, c.want})
	}
	defects = append(defects,
		defect{"panic", defectOutcome(defectPanic), defectPanic},
		defect{"no handler", defectOutcome(defectNoHandler), defectNoHandler})

	for _, d := range defects {
		o := d.got
		if o.Status != core.StatusFailed || o.Uncounted || len(o.Data) != 0 || o.Cause != "" || !o.RetryAt.IsZero() {
			t.Errorf("%s: outcome %+v, want a bare counted failure", d.name, o)
		}
		if o.Detail != defectOutcome(d.class).Detail || !strings.Contains(o.Detail, d.class) || strings.Contains(o.Detail, "/home/someone") {
			t.Errorf("%s: detail %q, want the fixed text naming %s", d.name, o.Detail, d.class)
		}
		if r, _ := outcomeApply(outcomeRecord(core.ActionStartEngineer), 5, o); r.Counted != 1 || r.Failures != 1 {
			t.Errorf("%s: recorded counts %+v, want a counted failure", d.name, countsOf(r))
		}
	}

	valid := []core.ActionOutcome{
		withData(outcomeOf(core.StatusDone, ""), `{"run":"r1"}`),
		withCause(outcomeOf(core.StatusFailed, "exit 3"), "sandbox-backend"),
		withUncounted(outcomeOf(core.StatusFailed, "never confirmed")),
		withNothingStarted(outcomeOf(core.StatusFailed, "read failed")),
		withNothingStarted(withUncounted(outcomeOf(core.StatusFailed, "waiting"))),
	}
	for _, s := range outcomeWaits {
		valid = append(valid, core.ActionOutcome{Status: s, RetryAt: outcomeNow.Add(time.Minute)})
	}
	for _, o := range valid {
		got, class := checkOutcome(core.ActionStartEngineer, o, nil)
		if class != "" || got.Status != o.Status || got.Detail != o.Detail || string(got.Data) != string(o.Data) ||
			got.Cause != o.Cause || got.Uncounted != o.Uncounted || got.NothingStarted != o.NothingStarted || !got.RetryAt.Equal(o.RetryAt) {
			t.Errorf("valid %s: got %+v class %q, want it unchanged", o.Status, got, class)
		}
	}
}

// TestResultInputPerOutcome checks that successive outcomes of one action
// give inputs with distinct identities that are valid after a JSON round
// trip and carry the recorded outcome and its ordinal.
func TestResultInputPerOutcome(t *testing.T) {
	r := outcomeRecord(core.ActionStartEngineer)
	seen := map[string]bool{}
	for i, o := range []core.ActionOutcome{
		outcomeOf(core.StatusFailed, "boom"),
		outcomeOf(core.StatusNoSandboxPlace, ""),
		outcomeOf(core.StatusFailed, "boom"),
		{Status: core.StatusDone, Data: json.RawMessage(`{"run":"r1"}`)},
	} {
		at := outcomeNow.Add(time.Duration(i) * time.Minute)
		var rec core.ActionOutcome
		r, rec = applyOutcome(r, o, at, 5, outcomeBackoff)
		in, err := resultInput(r, rec, at)
		if err != nil {
			t.Fatalf("outcome %d: %v", i+1, err)
		}
		if in.Kind != string(core.InputActionResult) || in.Project != outcomeProject || !in.At.Equal(at) || seen[in.Identity] {
			t.Errorf("outcome %d: input %s %q of %q at %v; want a new action-result of the project at %v", i+1, in.Kind, in.Identity, in.Project, in.At, at)
		}
		seen[in.Identity] = true
		var p core.ActionResultInput
		if err := json.Unmarshal(in.Payload, &p); err != nil {
			t.Fatalf("outcome %d: payload %s: %v", i+1, in.Payload, err)
		}
		decoded := core.Input{Kind: core.InputKind(in.Kind), Identity: in.Identity, Project: in.Project, At: in.At, Payload: p}
		if err := decoded.Validate(); err != nil {
			t.Errorf("outcome %d: decoded input: %v", i+1, err)
		}
		wantRef := core.ActionRef{Kind: core.ActionStartEngineer, Key: r.Key, Object: core.ObjectRef{Kind: core.ObjectUnit, ID: "obj-1"}}
		if p.Try != r.Tries || p.Action != wantRef || p.Outcome.Status != rec.Status || p.Outcome.Detail != rec.Detail || string(p.Outcome.Data) != string(rec.Data) {
			t.Errorf("outcome %d: payload %+v, want try %d of %+v with %+v", i+1, p, r.Tries, wantRef, rec)
		}
	}
	if len(seen) != 4 {
		t.Errorf("%d identities for 4 outcomes", len(seen))
	}
}

// TestResendRule checks that the re-check is skipped exactly for an
// execution under way at a crash and one whose start is unknown.
func TestResendRule(t *testing.T) {
	started := outcomeNow.Add(-time.Minute)
	fresh := outcomeRecord(core.ActionStartEngineer)
	crashed := fresh
	crashed.StartedAt = &started
	unknown, _ := outcomeApply(fresh, 5, outcomeOf(core.StatusStartUnknown, ""))
	failedAfterStart, _ := outcomeApply(crashed, 5, outcomeOf(core.StatusFailed, "boom"))
	placeWait, _ := outcomeApply(fresh, 5, outcomeOf(core.StatusNoSandboxPlace, ""))
	for _, c := range []struct {
		name string
		r    store.Action
		want bool
	}{
		{"pending", fresh, false},
		{"under way at a crash", crashed, true},
		{"start unknown", unknown, true},
		{"failed", failedAfterStart, false},
		{"no place", placeWait, false},
	} {
		if got := isResend(c.r); got != c.want {
			t.Errorf("%s: resend %v, want %v", c.name, got, c.want)
		}
	}
}

// TestPolicyLimit checks that the retry limit is the project's policy's, and
// the default for a project without a policy, for a policy that does not
// decode and for a service-level action.
func TestPolicyLimit(t *testing.T) {
	doc, err := json.Marshal(flow.Policy{Loops: flow.LoopLimits{ActionRetries: 4}})
	if err != nil {
		t.Fatal(err)
	}
	other := ids.ProjectID("0190a0b2-0000-7000-8000-0000000000c2")
	policies := []store.Policy{
		{Project: other, Document: json.RawMessage(`{"Loops":{"ActionRetries":"three"}}`)},
		{Project: outcomeProject, Document: doc},
	}
	for _, c := range []struct {
		name     string
		project  ids.ProjectID
		policies []store.Policy
		want     int
		wantErr  bool
	}{
		{"policy", outcomeProject, policies, 4, false},
		{"no policy", outcomeProject, policies[:1], 3, false},
		{"undecodable", other, policies, 3, true},
		{"service level", "", policies, 3, false},
	} {
		got, err := retryLimit(c.project, c.policies, 3)
		if got != c.want || (err != nil) != c.wantErr {
			t.Errorf("%s: limit %d, error %v; want %d, error %v", c.name, got, err, c.want, c.wantErr)
		}
	}
}

// TestBackoffRestartsWithTheCount checks that the wait after a failure
// follows the count toward the retry limit, so that an action restarted
// after many failures waits RetryMin again.
func TestBackoffRestartsWithTheCount(t *testing.T) {
	restarted := outcomeRecord(core.ActionCloseUnitIssue)
	restarted.Tries, restarted.Failures, restarted.Counted = 6, 6, 0
	r, _ := outcomeApply(restarted, 5, outcomeOf(core.StatusFailed, "boom"))
	if want := outcomeNow.Add(10 * time.Second); r.NextTryAt == nil || !r.NextTryAt.Equal(want) {
		t.Errorf("first failure after a restart: next %v, want %v", r.NextTryAt, want)
	}
	r, _ = outcomeApply(r, 5, outcomeOf(core.StatusFailed, "boom"))
	if want := outcomeNow.Add(20 * time.Second); r.NextTryAt == nil || !r.NextTryAt.Equal(want) {
		t.Errorf("second failure after a restart: next %v, want %v", r.NextTryAt, want)
	}
}
