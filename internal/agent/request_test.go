package agent

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func validStart() StartRequest {
	return StartRequest{
		Key:          "k-1",
		Kind:         KindEngineer,
		Owner:        Owner{Project: ids.New[ids.ProjectID](), Item: ids.New[ids.ItemID]()},
		Message:      "# Task",
		AllowedKinds: []string{"work_item_done"},
	}
}

func TestStartRequestValidate(t *testing.T) {
	if err := validStart().Validate(); err != nil {
		t.Fatalf("valid request: %v", err)
	}
	withCreds := validStart()
	withCreds.Credentials = []string{"GH_TOKEN"}
	if err := withCreds.Validate(); err != nil {
		t.Fatalf("engineer with credentials: %v", err)
	}

	cases := []struct {
		name   string
		mutate func(*StartRequest)
		field  string
	}{
		{"empty key", func(r *StartRequest) { r.Key = "" }, "Key"},
		{"blank key", func(r *StartRequest) { r.Key = "a b" }, "Key"},
		{"invalid kind", func(r *StartRequest) { r.Kind = "" }, "Kind"},
		{"owner mismatch", func(r *StartRequest) { r.Owner.Item = "" }, "Item"},
		{"blank message", func(r *StartRequest) { r.Message = " \n\t" }, "Message"},
		{"no allowed kinds", func(r *StartRequest) { r.AllowedKinds = nil }, "AllowedKinds"},
		{"empty allowed kind", func(r *StartRequest) { r.AllowedKinds = []string{"a", ""} }, "AllowedKinds"},
		{"repeated allowed kind", func(r *StartRequest) { r.AllowedKinds = []string{"a", "a"} }, "AllowedKinds"},
		{"empty credential", func(r *StartRequest) { r.Credentials = []string{""} }, "Credentials"},
		{"repeated credential", func(r *StartRequest) { r.Credentials = []string{"A", "A"} }, "Credentials"},
		{"credentials for reviewer", func(r *StartRequest) {
			r.Kind = KindReviewer
			r.Owner.Submission = ids.New[ids.SubmissionID]()
			r.Credentials = []string{"GH_TOKEN"}
		}, "Credentials"},
	}
	for _, c := range cases {
		r := validStart()
		c.mutate(&r)
		err := r.Validate()
		if !errors.Is(err, ErrInvalidRequest) || !strings.Contains(err.Error(), c.field) {
			t.Errorf("%s: error = %v, want ErrInvalidRequest naming %s", c.name, err, c.field)
		}
	}
}

func TestResumeRequestValidate(t *testing.T) {
	valid := func() ResumeRequest {
		return ResumeRequest{
			Key:          "k-1",
			Session:      ids.New[ids.SessionID](),
			Message:      "continue",
			AllowedKinds: []string{"x"},
			Credentials:  []string{"GH_TOKEN"},
		}
	}
	if err := valid().Validate(); err != nil {
		t.Fatalf("valid request: %v", err)
	}
	ok := valid()
	ok.EndedArchitect = EndedReopen
	if err := ok.Validate(); err != nil {
		t.Fatalf("with EndedArchitect: %v", err)
	}
	cases := []struct {
		name   string
		mutate func(*ResumeRequest)
		field  string
	}{
		{"empty key", func(r *ResumeRequest) { r.Key = "" }, "Key"},
		{"bad session", func(r *ResumeRequest) { r.Session = "s" }, "Session"},
		{"blank message", func(r *ResumeRequest) { r.Message = "  " }, "Message"},
		{"no allowed kinds", func(r *ResumeRequest) { r.AllowedKinds = nil }, "AllowedKinds"},
		{"repeated allowed kind", func(r *ResumeRequest) { r.AllowedKinds = []string{"x", "x"} }, "AllowedKinds"},
		{"empty credential", func(r *ResumeRequest) { r.Credentials = []string{""} }, "Credentials"},
		{"bad mode", func(r *ResumeRequest) { r.EndedArchitect = "other" }, "EndedArchitect"},
	}
	for _, c := range cases {
		r := valid()
		c.mutate(&r)
		err := r.Validate()
		if !errors.Is(err, ErrInvalidRequest) || !strings.Contains(err.Error(), c.field) {
			t.Errorf("%s: error = %v, want ErrInvalidRequest naming %s", c.name, err, c.field)
		}
	}
}

func at(h int) time.Time { return time.Date(2027, 1, 1, h, 0, 0, 0, time.UTC) }

func TestRunQueryMatches(t *testing.T) {
	p1, p2 := ids.New[ids.ProjectID](), ids.New[ids.ProjectID]()
	i1, i2 := ids.New[ids.ItemID](), ids.New[ids.ItemID]()
	running := RunRecord{ID: ids.New[ids.RunID](), Session: ids.New[ids.SessionID](), Kind: KindEngineer, Owner: Owner{Project: p1, Item: i1}}
	ended := running
	ended.ID = ids.New[ids.RunID]()
	ended.Outcome = &Outcome{Kind: OutcomeValidResult}
	ended.EndedAt = at(10)

	if err := (RunQuery{}).Validate(); !errors.Is(err, ErrInvalidRequest) {
		t.Errorf("empty query: %v", err)
	}
	if err := (RunQuery{Ended: true, EndedFrom: at(2), EndedTo: at(1)}).Validate(); !errors.Is(err, ErrInvalidRequest) {
		t.Errorf("reversed bounds: %v", err)
	}
	if err := (RunQuery{Ended: true, Kinds: []SessionKind{"x"}}).Validate(); !errors.Is(err, ErrInvalidRequest) {
		t.Errorf("bad kind: %v", err)
	}
	if err := (RunQuery{Running: true, Ended: true, EndedFrom: at(1), EndedTo: at(1)}).Validate(); err != nil {
		t.Errorf("valid query: %v", err)
	}

	cases := []struct {
		name string
		q    RunQuery
		r    RunRecord
		want bool
	}{
		{"running only matches running", RunQuery{Running: true}, running, true},
		{"running only skips ended", RunQuery{Running: true}, ended, false},
		{"ended only matches ended", RunQuery{Ended: true}, ended, true},
		{"ended only skips running", RunQuery{Ended: true}, running, false},
		{"both match running", RunQuery{Running: true, Ended: true}, running, true},
		{"both match ended", RunQuery{Running: true, Ended: true}, ended, true},
		{"runs list hit", RunQuery{Running: true, Runs: []ids.RunID{running.ID}}, running, true},
		{"runs list miss", RunQuery{Running: true, Runs: []ids.RunID{ended.ID}}, running, false},
		{"sessions list miss", RunQuery{Running: true, Sessions: []ids.SessionID{"x"}}, running, false},
		{"projects hit", RunQuery{Running: true, Projects: []ids.ProjectID{p2, p1}}, running, true},
		{"projects miss", RunQuery{Running: true, Projects: []ids.ProjectID{p2}}, running, false},
		{"items hit", RunQuery{Running: true, Items: []ids.ItemID{i1}}, running, true},
		{"items miss", RunQuery{Running: true, Items: []ids.ItemID{i2}}, running, false},
		{"kinds miss", RunQuery{Running: true, Kinds: []SessionKind{KindReviewer}}, running, false},
		{"window start included", RunQuery{Ended: true, EndedFrom: at(10)}, ended, true},
		{"window before start", RunQuery{Ended: true, EndedFrom: at(11)}, ended, false},
		{"window end excluded", RunQuery{Ended: true, EndedTo: at(10)}, ended, false},
		{"window after end", RunQuery{Ended: true, EndedTo: at(11)}, ended, true},
		{"window bounds both", RunQuery{Ended: true, EndedFrom: at(10), EndedTo: at(11)}, ended, true},
		{"window ignores running", RunQuery{Running: true, Ended: true, EndedFrom: at(20)}, running, true},
	}
	for _, c := range cases {
		if got := c.q.Matches(c.r); got != c.want {
			t.Errorf("%s: Matches = %v, want %v", c.name, got, c.want)
		}
	}
}

func TestSessionQueryMatches(t *testing.T) {
	p1, p2 := ids.New[ids.ProjectID](), ids.New[ids.ProjectID]()
	i1, i2 := ids.New[ids.ItemID](), ids.New[ids.ItemID]()
	s := SessionRecord{
		ID: ids.New[ids.SessionID](), Kind: KindArchitect, State: SessionIdle,
		Owner: Owner{Project: p1, Item: i1}, SandboxID: ids.New[ids.SandboxID](),
	}
	if !(SessionQuery{}).Matches(s) {
		t.Error("empty query should match")
	}
	cases := []struct {
		name string
		q    SessionQuery
		want bool
	}{
		{"sessions hit", SessionQuery{Sessions: []ids.SessionID{s.ID}}, true},
		{"sessions miss", SessionQuery{Sessions: []ids.SessionID{"x"}}, false},
		{"projects hit", SessionQuery{Projects: []ids.ProjectID{p2, p1}}, true},
		{"projects miss", SessionQuery{Projects: []ids.ProjectID{p2}}, false},
		{"items hit", SessionQuery{Items: []ids.ItemID{i1}}, true},
		{"items miss", SessionQuery{Items: []ids.ItemID{i2}}, false},
		{"kinds hit", SessionQuery{Kinds: []SessionKind{KindArchitect}}, true},
		{"kinds miss", SessionQuery{Kinds: []SessionKind{KindEngineer}}, false},
		{"states hit", SessionQuery{States: []SessionState{SessionIdle, SessionEnded}}, true},
		{"states miss", SessionQuery{States: []SessionState{SessionRunning}}, false},
		{"sandboxes hit", SessionQuery{Sandboxes: []ids.SandboxID{s.SandboxID}}, true},
		{"sandboxes miss", SessionQuery{Sandboxes: []ids.SandboxID{"x"}}, false},
		{"every list must pass", SessionQuery{Kinds: []SessionKind{KindArchitect}, States: []SessionState{SessionRunning}}, false},
	}
	for _, c := range cases {
		if got := c.q.Matches(s); got != c.want {
			t.Errorf("%s: Matches = %v, want %v", c.name, got, c.want)
		}
	}
	if err := (SessionQuery{Kinds: []SessionKind{"x"}}).Validate(); !errors.Is(err, ErrInvalidRequest) {
		t.Errorf("bad kind: %v", err)
	}
	if err := (SessionQuery{States: []SessionState{"x"}}).Validate(); !errors.Is(err, ErrInvalidRequest) {
		t.Errorf("bad state: %v", err)
	}
	if err := (SessionQuery{}).Validate(); err != nil {
		t.Errorf("empty query: %v", err)
	}
}
