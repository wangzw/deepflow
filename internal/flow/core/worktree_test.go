package core_test

import (
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const wtUnit = ids.ItemID("0190a0b2-0000-7000-8000-000000000a01")

func TestWorktreeRequester(t *testing.T) {
	checkEnum(t, "WorktreeRequester", core.WorktreeRequester("").Values(), core.ParseWorktreeRequester)
	want := []core.WorktreeRequester{"plan", "engineer"}
	if got := core.WorktreeRequester("").Values(); !slices.Equal(got, want) {
		t.Errorf("Values = %q, want %q", got, want)
	}
	for _, s := range []string{"", "Plan", "architect", " engineer"} {
		if _, err := core.ParseWorktreeRequester(s); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("ParseWorktreeRequester(%q) = %v, want ErrInvalid", s, err)
		}
	}
}

func TestWorkBranchGone(t *testing.T) {
	encode := func(c core.SubmissionChecked) json.RawMessage {
		raw, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	gone := json.RawMessage(`{"work_branch_gone":true}`)
	outcome := func(s core.ActionStatus, data string) core.ActionOutcome {
		return core.ActionOutcome{Status: s, Data: json.RawMessage(data)}
	}
	for name, tc := range map[string]struct {
		o    core.ActionOutcome
		want bool
	}{
		"done, gone":          {core.ActionOutcome{Status: core.StatusDone, Data: gone}, true},
		"done, check's data":  {core.ActionOutcome{Status: core.StatusDone, Data: encode(core.SubmissionChecked{WorktreeChecked: core.WorktreeChecked{WorkBranchGone: true}})}, true},
		"done, rebuilt":       {core.ActionOutcome{Status: core.StatusDone, Data: encode(core.SubmissionChecked{WorktreeChecked: core.WorktreeChecked{WorktreeRebuilt: true}, Passed: true})}, false},
		"done, no data":       {outcome(core.StatusDone, ""), false},
		"done, null":          {outcome(core.StatusDone, "null"), false},
		"done, not JSON":      {outcome(core.StatusDone, "gone"), false},
		"done, not an object": {outcome(core.StatusDone, "[true]"), false},
		"done, marker false":  {outcome(core.StatusDone, `{"work_branch_gone":false}`), false},
		"done, not a bool":    {outcome(core.StatusDone, `{"work_branch_gone":"true"}`), false},
		"failed, gone":        {core.ActionOutcome{Status: core.StatusFailed, Data: gone}, false},
		"retry limit, gone":   {core.ActionOutcome{Status: core.StatusRetryLimit, Data: gone}, false},
		"not executed, gone":  {core.ActionOutcome{Status: core.StatusNotExecuted, Data: gone}, false},
	} {
		if got := core.WorkBranchGone(tc.o); got != tc.want {
			t.Errorf("%s: WorkBranchGone = %v, want %v", name, got, tc.want)
		}
	}
}

// TestBranchStartValidate checks that a start on a unit's submission must
// name its commit, the rule a session brief's start follows.
func TestBranchStartValidate(t *testing.T) {
	for name, s := range map[string]core.BranchStart{
		"target branch":                   {},
		"target branch with counterparts": {Included: []ids.ItemID{wtUnit}},
		"unit's submission":               {Commit: "c1", Source: wtUnit},
	} {
		if err := s.Validate(); err != nil {
			t.Errorf("%s: Validate = %v", name, err)
		}
	}
	if err := (core.BranchStart{Source: wtUnit}).Validate(); !errors.Is(err, core.ErrInvalid) || !strings.Contains(err.Error(), string(wtUnit)) {
		t.Errorf("start on a unit without a commit: Validate = %v, want ErrInvalid naming the unit", err)
	}
}

// TestWorktreeActionData checks that the arguments and data of
// prepare-worktree and check-submission keep every field through JSON.
func TestWorktreeActionData(t *testing.T) {
	at := time.Date(2027, 1, 2, 3, 4, 5, 6, time.UTC)
	run, sub := ids.New[ids.RunID](), ids.New[ids.SubmissionID]()
	other := ids.New[ids.ItemID]()
	artifact := func(p string) *port.Artifact { return &port.Artifact{Path: p, Digest: "sha256:" + p} }
	for _, v := range []any{
		&core.PrepareWorktreeArgs{
			Target: "main", Path: ".workflow/units/u/worktree", Branch: "unit/u",
			Start:   core.BranchStart{Commit: "c0", Source: wtUnit, Included: []ids.ItemID{wtUnit}, NotIncluded: []ids.ItemID{other}},
			Replace: "c-old", OpenIssue: true, IssueTitle: "title", Timeout: time.Minute,
		},
		&core.WorktreePrepared{
			Issue: &port.IssueRef{Ref: "r", URL: "https://example.invalid/1"}, Path: "p", Branch: "b",
			StartCommit: "c0", StartUnit: wtUnit, AlreadyPresent: true, Replaced: true,
		},
		&core.CheckSubmissionArgs{
			Kind: kinds.KindEngineerSubmit, Run: run, Submission: sub, Tip: "c2", StartCommit: "c0",
			Path: "p", Branch: "b", PlanVersion: 3, Commits: true, Since: at, ExportDir: ".workflow/units/u",
			Timeout: time.Minute,
		},
		&core.SubmissionChecked{
			WorktreeChecked: core.WorktreeChecked{WorkBranchGone: true, WorktreeRebuilt: true},
			Passed:          true, Problems: []string{"worktree-dirty"},
			Commits:  &port.CommitRange{Base: "c0", Tip: "c2"},
			Evidence: artifact("evidence"), Report: artifact("report"), Export: artifact("export"),
			Size: &port.ChangeSize{Files: 1, CodeAdded: 2}, Kind: kinds.KindEngineerReport, Run: run,
			Submission: sub, PlanVersion: 3,
		},
	} {
		want := reflect.ValueOf(v).Elem()
		for i := range want.NumField() {
			if want.Field(i).IsZero() {
				t.Errorf("%s.%s is not set in the sample", want.Type().Name(), want.Type().Field(i).Name)
			}
		}
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("%s: encode: %v", want.Type().Name(), err)
		}
		got := reflect.New(want.Type())
		if err := json.Unmarshal(raw, got.Interface()); err != nil {
			t.Fatalf("%s: decode: %v", want.Type().Name(), err)
		}
		if !reflect.DeepEqual(got.Elem().Interface(), want.Interface()) {
			t.Errorf("%s: round trip gave %+v, want %+v", want.Type().Name(), got.Elem().Interface(), want.Interface())
		}
	}
}
