package store

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

type writeFn = func(ctx context.Context, tx *gorm.DB) error

// commit runs fn in a Transact of s that commits whatever fn returns, so that
// a refused write that changed something would leave the change behind, and
// returns fn's error.
func commit(t *testing.T, s *Store, ctx context.Context, fn writeFn) error {
	t.Helper()
	var fnErr error
	if err := s.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		fnErr = fn(ctx, tx)
		return nil
	}); err != nil {
		t.Fatalf("Transact: %v", err)
	}
	return fnErr
}

func mustCommit(t *testing.T, s *Store, ctx context.Context, fn writeFn) {
	t.Helper()
	if err := commit(t, s, ctx, fn); err != nil {
		t.Fatalf("write: %v", err)
	}
}

func readProject(t *testing.T, s *Store, ctx context.Context, project ids.ProjectID) ProjectRecord {
	t.Helper()
	p, err := s.Project(ctx, nil, project)
	if err != nil {
		t.Fatalf("Project(%s): %v", project, err)
	}
	return p
}

// checkRefused checks that err matches sentinel and names field right after
// the sentinel's text.
func checkRefused(t *testing.T, what string, err, sentinel error, field string) {
	t.Helper()
	if !errors.Is(err, sentinel) || !strings.Contains(err.Error(), ": "+field+" ") {
		t.Errorf("%s: %v, want %v naming %s", what, err, sentinel, field)
	}
}

var ones = Counters{NextEntrySeq: 1, NextReportNumber: 1, NextSegmentNumber: 1, NextEventSeq: 1}

// TestProjectRowCreatedByFirstWrite checks that each write for a project
// without a row creates the row with the default params and counters of 1,
// in the writing tenant only.
func TestProjectRowCreatedByFirstWrite(t *testing.T) {
	s, tn := openSeqStore(t)
	writes := []struct {
		project ids.ProjectID
		write   func(ctx context.Context, tx *gorm.DB, p ids.ProjectID) error
	}{
		{"project-f", func(ctx context.Context, tx *gorm.DB, p ids.ProjectID) error {
			return s.PutParams(ctx, tx, p, train.DefaultParams())
		}},
		{"project-e", func(ctx context.Context, tx *gorm.DB, p ids.ProjectID) error {
			return s.SetPaused(ctx, tx, p, time.Time{})
		}},
		{"project-d", func(ctx context.Context, tx *gorm.DB, p ids.ProjectID) error { return s.SetSandbox(ctx, tx, p, nil) }},
		{"project-c", func(ctx context.Context, tx *gorm.DB, p ids.ProjectID) error {
			return s.AdvanceCounters(ctx, tx, p, ones)
		}},
		{"project-b", func(ctx context.Context, tx *gorm.DB, p ids.ProjectID) error {
			return s.PutTarget(ctx, tx, TargetRecord{Project: p, Target: "main"})
		}},
		{"project-a", func(ctx context.Context, tx *gorm.DB, p ids.ProjectID) error {
			return s.PutEntry(ctx, tx, testEntry(p, 1, "unit-1", "main", train.EntryQueued))
		}},
	}
	var names []string
	for _, w := range writes {
		mustCommit(t, s, tn.first, func(ctx context.Context, tx *gorm.DB) error { return w.write(ctx, tx, w.project) })
		checkRecord(t, string(w.project), readProject(t, s, tn.first, w.project),
			ProjectRecord{Project: w.project, Known: true, Params: train.DefaultParams(), Counters: ones})
		names = append(names, string(w.project))
	}
	slices.Sort(names)
	all, err := s.Projects(tn.first, nil)
	checkNames(t, "Projects", all, err, func(p ProjectRecord) string { return string(p.Project) }, names...)
	all, err = s.Projects(tn.second, nil)
	checkNames(t, "Projects of the other tenant", all, err, func(p ProjectRecord) string { return string(p.Project) })
}

// TestPutParamsValidates checks that PutParams stores the params and that
// params train refuses are ErrInvalid and change nothing, not even create the
// project's row.
func TestPutParamsValidates(t *testing.T) {
	s, tn := openSeqStore(t)
	params := train.DefaultParams()
	params.BasicCheckCommand, params.BuildCredentials, params.MaxSegments = "make check", []string{"NPM_KEY"}, 3
	mustCommit(t, s, tn.first, func(ctx context.Context, tx *gorm.DB) error { return s.PutParams(ctx, tx, projA, params) })

	invalid := params
	invalid.MaxSegments = 0
	for _, project := range []ids.ProjectID{projA, projB} {
		err := commit(t, s, tn.first, func(ctx context.Context, tx *gorm.DB) error {
			return s.PutParams(ctx, tx, project, invalid)
		})
		if !errors.Is(err, ErrInvalid) || !errors.Is(err, train.ErrInvalidRequest) || !strings.Contains(err.Error(), "MaxSegments") {
			t.Errorf("PutParams(%s) of invalid params: %v, want ErrInvalid and train.ErrInvalidRequest naming MaxSegments", project, err)
		}
	}
	checkRecord(t, "params after the refusal", readProject(t, s, tn.first, projA),
		ProjectRecord{Project: projA, Known: true, Params: params, Counters: ones})
	if p := readProject(t, s, tn.first, projB); p.Known {
		t.Errorf("project %s has a row after a refused PutParams", projB)
	}
	if got := s.ChangeSeq(); got != 1 {
		t.Errorf("sequence = %d, want 1", got)
	}
}

// TestPauseAndSandboxConditions checks that SetPaused and SetSandbox set and
// clear their conditions without touching the rest of the project's row, and
// that the sandbox condition stores the credential names as given.
func TestPauseAndSandboxConditions(t *testing.T) {
	s, tn := openSeqStore(t)
	params := train.DefaultParams()
	params.BuildCredentials = []string{"NPM_KEY", "DEPLOY_KEY"}
	want := ProjectRecord{Project: projA, Known: true, Params: params, Counters: Counters{3, 2, 4, 5}}
	mustCommit(t, s, tn.first, func(ctx context.Context, tx *gorm.DB) error {
		if err := s.PutParams(ctx, tx, projA, params); err != nil {
			return err
		}
		return s.AdvanceCounters(ctx, tx, projA, want.Counters)
	})
	missing := &SandboxRecord{Cause: train.SandboxCredentialsMissing, Credentials: []string{"NPM_KEY", "DEPLOY_KEY"}}
	mounted := SandboxRecord{Cause: train.SandboxMountRejected, Directory: "/data/cache"}
	mountedGiven := mounted
	mountedGiven.Credentials = []string{}
	for _, step := range []struct {
		name          string
		pause         bool
		since         time.Time
		sandbox, want *SandboxRecord
	}{
		{name: "pause", pause: true, since: minutes(5)},
		{name: "credentials missing", sandbox: missing, want: missing},
		{name: "resume", pause: true},
		{name: "mount rejected", sandbox: &mountedGiven, want: &mounted},
		{name: "cleared"},
	} {
		mustCommit(t, s, tn.first, func(ctx context.Context, tx *gorm.DB) error {
			if step.pause {
				return s.SetPaused(ctx, tx, projA, step.since)
			}
			return s.SetSandbox(ctx, tx, projA, step.sandbox)
		})
		if step.pause {
			want.PausedSince = step.since
		} else {
			want.Sandbox = step.want
		}
		checkRecord(t, step.name, readProject(t, s, tn.first, projA), want)
		if step.name == "credentials missing" {
			var row projectRow
			if err := tn.db.WithContext(tn.first).Take(&row, "project_id = ?", projA).Error; err != nil {
				t.Fatalf("read the project's row: %v", err)
			}
			if !slices.Equal(row.SandboxCredentials, missing.Credentials) {
				t.Errorf("stored credentials = %q, want the names %q", row.SandboxCredentials, missing.Credentials)
			}
		}
	}
}

// TestCountersOnlyGrow checks that AdvanceCounters accepts equal and larger
// counters, refuses a smaller one of any of the four with ErrConflict and no
// counter changed, and keeps projects and tenants apart.
func TestCountersOnlyGrow(t *testing.T) {
	s, tn := openSeqStore(t)
	advance := func(ctx context.Context, project ids.ProjectID, c Counters) error {
		return commit(t, s, ctx, func(ctx context.Context, tx *gorm.DB) error { return s.AdvanceCounters(ctx, tx, project, c) })
	}
	checkCounters := func(what string, ctx context.Context, project ids.ProjectID, want Counters) {
		t.Helper()
		if got := readProject(t, s, ctx, project).Counters; got != want {
			t.Errorf("%s: counters = %+v, want %+v", what, got, want)
		}
	}
	stored := Counters{NextEntrySeq: 5, NextReportNumber: 3, NextSegmentNumber: 7, NextEventSeq: 2}
	for _, c := range []Counters{stored, stored, {6, 3, 9, 2}} {
		if err := advance(tn.first, projA, c); err != nil {
			t.Fatalf("AdvanceCounters(%+v): %v", c, err)
		}
		stored = c
		checkCounters("after advancing", tn.first, projA, stored)
	}
	for i, smaller := range []Counters{{5, 9, 9, 9}, {9, 2, 9, 9}, {9, 9, 8, 9}, {9, 9, 9, 1}} {
		checkRefused(t, "a smaller "+counterNames[i], advance(tn.first, projA, smaller), ErrConflict, "Counters."+counterNames[i])
		checkCounters("after a smaller "+counterNames[i], tn.first, projA, stored)
	}

	checkCounters("another project", tn.first, projB, ones)
	checkCounters("another tenant", tn.second, projA, ones)
	if err := advance(tn.second, projA, Counters{2, 2, 2, 2}); err != nil {
		t.Fatalf("AdvanceCounters in the other tenant: %v", err)
	}
	if err := advance(tn.first, projB, ones); err != nil {
		t.Fatalf("AdvanceCounters of another project: %v", err)
	}
	checkCounters("the other tenant's", tn.second, projA, Counters{2, 2, 2, 2})
	checkCounters("the first tenant's", tn.first, projA, stored)
}

// TestPutTargetReplaces checks that PutTarget inserts a target branch and
// replaces every field of a stored one, zero values included, leaving other
// target branches alone.
func TestPutTargetReplaces(t *testing.T) {
	s, tn := openSeqStore(t)
	release := TargetRecord{Project: projA, Target: "release", Tip: "tip-r", TargetExists: true}
	main := TargetRecord{
		Project: projA, Target: "main", Tip: "tip-1", TargetExists: true, Broken: true, FailingCommit: "bad",
		LastPassingCommit: "good", TipCheckRetries: 2, WaiveRefused: true, TipReadKey: "read-1",
	}
	recovered := TargetRecord{Project: projA, Target: "main", Tip: "tip-2", TargetExists: true, LastPassingCommit: "tip-2"}
	for _, step := range [][]TargetRecord{{release, main}, {recovered}} {
		mustCommit(t, s, tn.first, func(ctx context.Context, tx *gorm.DB) error {
			for _, target := range step {
				if err := s.PutTarget(ctx, tx, target); err != nil {
					return err
				}
			}
			return nil
		})
	}
	got, err := s.Targets(tn.first, nil, TargetFilter{})
	if err != nil || len(got) != 2 {
		t.Fatalf("Targets = %+v, %v; want two target branches", got, err)
	}
	checkRecord(t, "replaced target branch", got[0], recovered)
	checkRecord(t, "other target branch", got[1], release)
}

// TestProjectEntryWritesValidate checks that each write refuses a record or
// argument without a required field with ErrInvalid naming the field, before
// any statement runs.
func TestProjectEntryWritesValidate(t *testing.T) {
	s, tn := openSeqStore(t)
	entry := func(change func(*EntryRecord)) writeFn {
		e := testEntry(projA, 1, "unit-1", "main", train.EntryQueued)
		e.Dependencies = []train.Dependency{{Unit: "unit-2", Until: train.StepLanded}}
		change(&e)
		return func(ctx context.Context, tx *gorm.DB) error { return s.PutEntry(ctx, tx, e) }
	}
	for _, c := range []struct {
		field string
		write writeFn
	}{
		{"project", func(ctx context.Context, tx *gorm.DB) error { return s.PutParams(ctx, tx, "", train.DefaultParams()) }},
		{"project", func(ctx context.Context, tx *gorm.DB) error { return s.SetPaused(ctx, tx, "", minutes(1)) }},
		{"project", func(ctx context.Context, tx *gorm.DB) error { return s.SetSandbox(ctx, tx, "", nil) }},
		{"SandboxRecord.Cause", func(ctx context.Context, tx *gorm.DB) error {
			return s.SetSandbox(ctx, tx, projA, &SandboxRecord{Directory: "/data/cache"})
		}},
		{"project", func(ctx context.Context, tx *gorm.DB) error { return s.AdvanceCounters(ctx, tx, "", ones) }},
		{"Counters.NextSegmentNumber", func(ctx context.Context, tx *gorm.DB) error {
			return s.AdvanceCounters(ctx, tx, projA, Counters{1, 1, 0, 1})
		}},
		{"TargetRecord.Project", func(ctx context.Context, tx *gorm.DB) error {
			return s.PutTarget(ctx, tx, TargetRecord{Target: "main"})
		}},
		{"TargetRecord.Target", func(ctx context.Context, tx *gorm.DB) error {
			return s.PutTarget(ctx, tx, TargetRecord{Project: projA})
		}},
		{"EntryRecord.Project", entry(func(e *EntryRecord) { e.Project = "" })},
		{"EntryRecord.Seq", entry(func(e *EntryRecord) { e.Seq = 0 })},
		{"EntryRecord.Unit", entry(func(e *EntryRecord) { e.Unit = "" })},
		{"EntryRecord.Approval", entry(func(e *EntryRecord) { e.Approval = "" })},
		{"EntryRecord.Target", entry(func(e *EntryRecord) { e.Target = "" })},
		{"EntryRecord.Priority", entry(func(e *EntryRecord) { e.Priority = "" })},
		{"EntryRecord.Range.From", entry(func(e *EntryRecord) { e.Range.From = "" })},
		{"EntryRecord.Range.To", entry(func(e *EntryRecord) { e.Range.To = "" })},
		{"EntryRecord.State", entry(func(e *EntryRecord) { e.State = "" })},
		{"EntryRecord.StateSince", entry(func(e *EntryRecord) { e.StateSince = time.Time{} })},
		{"EntryRecord.SubmittedAt", entry(func(e *EntryRecord) { e.SubmittedAt = time.Time{} })},
		{"EntryRecord.Dependencies[0].Unit", entry(func(e *EntryRecord) { e.Dependencies[0].Unit = "" })},
		{"EntryRecord.Dependencies[0].Until", entry(func(e *EntryRecord) { e.Dependencies[0].Until = "" })},
		{"EntryRecord.Dependencies[1]", entry(func(e *EntryRecord) {
			e.Dependencies = append(e.Dependencies, train.Dependency{Unit: "unit-2", Until: train.StepBoarded})
		})},
	} {
		checkRefused(t, "write without "+c.field, commit(t, s, tn.first, c.write), ErrInvalid, c.field)
	}
	all, err := s.Projects(tn.first, nil)
	checkNames(t, "Projects after the refused writes", all, err, func(p ProjectRecord) string { return string(p.Project) })
	if got := s.ChangeSeq(); got != 0 {
		t.Errorf("sequence = %d, want 0", got)
	}
}
