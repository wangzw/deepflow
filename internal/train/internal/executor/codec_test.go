package executor

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
)

// unknownAction is a core action type the codec does not know.
type unknownAction struct{ core.Fetch }

// TestActionEncodingRoundTrip checks that every core action type encodes to its kind and a payload that decodes
// to the action's fields, with the tip and the changed files of a read conclusion's segment and whether an observed
// branch was found missing taken from the state after the decision; that a replay's committer time is the time its
// record was first written, that a Cleanup splits into a close and a delete record, either absent when its field is
// empty, and that an unknown action type is an error naming it.
func TestActionEncodingRoundTrip(t *testing.T) {
	now := time.Date(2027, 1, 1, 8, 30, 15, 987654321, time.FixedZone("CST", 8*3600))
	fix := &core.FixedSegment{Base: "b1", Tip: "f1", Fixes: []core.CommitRef{"x1", "x2"}}
	after := core.State{
		Branch: core.TargetBranch{Name: "main", Missing: true},
		Segments: []core.Segment{
			{ID: 6, Tip: "t6", CheckRequest: "req-0", ChangedFiles: []string{"z.go"}},
			{ID: 7, Tip: "t7", CheckRequest: "req-1", ChangedFiles: []string{"a.go", "b.go"}},
		},
	}
	observed := core.ReadTip{
		Target: "main", Candidates: []core.CommitRef{"t7", "v5", "c0"},
		Branches: []core.BranchTip{{Branch: "train/7", Tip: "t7"}}, Recorded: "c0", ChecksOf: "c0",
	}
	cases := []struct {
		action core.Action
		kind   train.ActionKind
		want   any
	}{
		{core.Fetch{Location: "/loc", Target: "main"}, train.ActionFetch, fetchPayload{Location: "/loc", Target: "main"}},
		{
			core.Replay{Location: "/loc", Base: "b1", Commits: core.CommitRange{From: "c0", To: "c1"}, Fix: fix},
			train.ActionReplay,
			replayPayload{
				Location: "/loc", Base: "b1", From: "c0", To: "c1",
				Fix:           &fixPayload{Base: "b1", Tip: "f1", Fixes: []core.CommitRef{"x1", "x2"}},
				CommitterTime: time.Date(2027, 1, 1, 0, 30, 15, 0, time.UTC),
			},
		},
		{
			core.Replay{Location: "/loc", Base: "b1", Commits: core.CommitRange{From: "c0", To: "c1"}},
			train.ActionReplay,
			replayPayload{
				Location: "/loc", Base: "b1", From: "c0", To: "c1", CommitterTime: time.Date(2027, 1, 1, 0, 30, 15, 0, time.UTC),
			},
		},
		{
			core.RunBasicCheck{Location: "/loc", Tip: "t1", Command: "make check", Credentials: []string{"NPM_TOKEN"}},
			train.ActionBasicCheck,
			basicCheckPayload{Location: "/loc", Tip: "t1", Command: "make check", Credentials: []string{"NPM_TOKEN"}},
		},
		{core.Push{Location: "/loc", Tip: "t1", Branch: "train/7"}, train.ActionPush, pushPayload{Location: "/loc", Tip: "t1", Branch: "train/7"}},
		{core.StartCheck{Branch: "train/7", Tip: "t1"}, train.ActionStartCheck, startCheckPayload{Branch: "train/7", Tip: "t1"}},
		{
			core.ReadConclusion{Request: "req-1"},
			train.ActionReadConclusion,
			conclusionPayload{Request: "req-1", Tip: "t7", ChangedFiles: []string{"a.go", "b.go"}},
		},
		{core.ReadConclusion{Request: "req-9"}, train.ActionReadConclusion, conclusionPayload{Request: "req-9"}},
		{core.CancelCheck{CheckRequest: "req-1"}, train.ActionCancelCheck, requestPayload{Request: "req-1"}},
		{core.FastForward{Target: "main", From: "b1", To: "t1"}, train.ActionFastForward, fastForwardPayload{Target: "main", From: "b1", To: "t1"}},
		{
			observed, train.ActionReadTip,
			tipReadPayload{
				Target: "main", Candidates: []core.CommitRef{"t7", "v5", "c0"},
				Branches: []branchTipPayload{{Branch: "train/7", Tip: "t7"}}, Recorded: "c0", ChecksOf: "c0", Missing: true,
			},
		},
		{core.RetryTipCheck{Target: "main", Tip: "c0"}, train.ActionRetryTipCheck, retryTipPayload{Target: "main", Tip: "c0"}},
		{
			core.CheckLandedPage{Target: "main", Tip: "c0", Below: 5},
			train.ActionCheckLanded,
			landedPagePayload{Target: "main", Tip: "c0", Below: 5},
		},
		{
			core.RunBasicCheck{Location: "/loc", Tip: "b1", Command: "make check", Credentials: []string{"NPM_TOKEN"}, Base: true},
			train.ActionBasicCheck,
			map[string]any{"location": "/loc", "tip": "b1", "command": "make check", "credentials": []any{"NPM_TOKEN"}, "base": true},
		},
		{core.Restore{Location: "/loc"}, train.ActionRestore, map[string]any{"location": "/loc"}},
		{core.ResumeSandbox{}, train.ActionResumeSandbox, map[string]any{}},
		{core.CheckCredentials{Names: []string{"NPM_TOKEN"}}, train.ActionCheckCredentials, map[string]any{"credentials": []any{"NPM_TOKEN"}}},
		{
			core.CheckContains{Target: "main", Commits: []core.CommitRef{"v1", "v2"}},
			train.ActionCheckContains,
			map[string]any{"target": "main", "commits": []any{"v1", "v2"}},
		},
		{core.RetryCheck{CheckRequest: "req-1"}, train.ActionRetryCheck, requestPayload{Request: "req-1"}},
	}
	for _, c := range cases {
		specs, err := encodeAction(c.action, after, now)
		if err != nil || len(specs) != 1 {
			t.Errorf("encodeAction(%T) = %d records, %v; want one", c.action, len(specs), err)
			continue
		}
		if specs[0].kind != c.kind || specs[0].key != "" {
			t.Errorf("encodeAction(%T): kind %q, key %q; want %q and the action's empty key", c.action, specs[0].kind, specs[0].key, c.kind)
		}
		checkPayload(t, specs[0].payload, c.want)
	}
	if specs, err := encodeAction(observed, core.State{}, now); err != nil || len(specs) != 1 ||
		decoded[tipReadPayload](t, specs[0].payload).Missing {
		t.Errorf("observation issued by a decision that left the branch present: %+v, %v; want it not missing", specs, err)
	}

	cleanups := []struct {
		action core.Cleanup
		kinds  []train.ActionKind
		keys   []string
		want   []any
	}{
		{
			core.Cleanup{CheckRequest: "req-1", Branch: "train/7"},
			[]train.ActionKind{train.ActionCloseCheckRequest, train.ActionDeleteBranch},
			[]string{"/close", "/delete"},
			[]any{requestPayload{Request: "req-1"}, branchPayload{Branch: "train/7"}},
		},
		{core.Cleanup{Branch: "train/7"}, []train.ActionKind{train.ActionDeleteBranch}, []string{"/delete"}, []any{branchPayload{Branch: "train/7"}}},
		{core.Cleanup{CheckRequest: "req-1"}, []train.ActionKind{train.ActionCloseCheckRequest}, []string{"/close"}, []any{requestPayload{Request: "req-1"}}},
		{core.Cleanup{}, nil, nil, nil},
	}
	for _, c := range cleanups {
		specs, err := encodeAction(c.action, after, now)
		if err != nil || len(specs) != len(c.kinds) {
			t.Errorf("encodeAction(%+v) = %d records, %v; want %d", c.action, len(specs), err, len(c.kinds))
			continue
		}
		for i, s := range specs {
			if s.kind != c.kinds[i] || string(s.key) != c.keys[i] {
				t.Errorf("encodeAction(%+v)[%d]: kind %q, key %q; want %q, %q", c.action, i, s.kind, s.key, c.kinds[i], c.keys[i])
			}
			checkPayload(t, s.payload, c.want[i])
		}
	}

	if _, err := encodeAction(unknownAction{}, after, now); err == nil || !strings.Contains(err.Error(), "unknownAction") {
		t.Errorf("encodeAction of an unknown type: %v, want an error naming it", err)
	}

	checkCommitterTimeKept(t)
}

// checkCommitterTimeKept checks that a replay emitted again after its record ended keeps the committer time of its
// first recording.
func checkCommitterTimeKept(t *testing.T) {
	t.Helper()
	env := newTestEnv(t)
	line := env.line(t)
	deliver(t, env, line, submit(), nil)
	fetch := env.record(t, "fetch/4/7")
	deliver(t, env, line, core.FetchDone{Key: "fetch/4/7", Tip: "c0"}, env.exec.finish(fetch, outcome{}, line.now))
	replay := line.action("replay/4/7")
	first := env.record(t, "replay/4/7")
	committed := decoded[replayPayload](t, first.Payload).CommitterTime
	if want := line.now.UTC().Truncate(time.Second); !committed.Equal(want) {
		t.Fatalf("committer time of the first recording %v, want %v", committed, want)
	}

	failed := outcome{failure: &failure{class: train.BlockedOther, lastError: "script step failed"}}
	env.commit(t, env.exec.finish(first, failed, line.now.Add(time.Minute)))
	env.recordActions(t, []core.Action{replay}, line.now.Add(time.Hour))
	renewed := env.record(t, "replay/4/7")
	if renewed.Seq <= first.Seq || !renewed.FinishedAt.IsZero() {
		t.Fatalf("replay after its failed end: Seq %d, finished %v; want renewed above %d", renewed.Seq, renewed.FinishedAt, first.Seq)
	}
	if got := decoded[replayPayload](t, renewed.Payload).CommitterTime; !got.Equal(committed) {
		t.Errorf("committer time after the renewal %v, want the first recording's %v", got, committed)
	}
}

func checkPayload(t *testing.T, payload json.RawMessage, want any) {
	t.Helper()
	got := reflect.New(reflect.TypeOf(want))
	if err := json.Unmarshal(payload, got.Interface()); err != nil {
		t.Errorf("decode %s into %T: %v", payload, want, err)
		return
	}
	if !reflect.DeepEqual(got.Elem().Interface(), want) {
		t.Errorf("payload %s decodes to %+v, want %+v", payload, got.Elem().Interface(), want)
	}
}

func decoded[T any](t *testing.T, payload json.RawMessage) T {
	t.Helper()
	var p T
	if err := json.Unmarshal(payload, &p); err != nil {
		t.Fatalf("decode %s into %T: %v", payload, p, err)
	}
	return p
}
