package store

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

var fetchEpoch = time.Date(2027, 1, 1, 10, 0, 0, 123456789, time.FixedZone("UTC+8", 8*3600))

func mustInsertFetch(t *testing.T, ctx context.Context, tx *gorm.DB, f Fetch) Fetch {
	t.Helper()
	got, err := InsertFetch(ctx, tx, f)
	if err != nil {
		t.Fatalf("InsertFetch: %v", err)
	}
	return got
}

func TestFetchRecordInsert(t *testing.T) {
	tn := openTenants(t)
	ctx, db := tn.first, tn.db
	project := ids.New[ids.ProjectID]()
	sb := runningSandbox(t, ctx, db, "sb", project)
	service := runningSandbox(t, ctx, db, "service", "")
	cmd := mustInsertCommand(t, ctx, db, newTestCommand("cmd", sb.ID, exec.CommandStarting))
	other := mustInsertCommand(t, ctx, db, newTestCommand("other", service.ID, exec.CommandStarting))

	ok := Fetch{Command: cmd.ID, Seq: 99, Project: ids.New[ids.ProjectID](), Origin: "origin-1", At: fetchEpoch, Names: []string{"a", "b"}, OK: true}
	bad := Fetch{
		Command: cmd.ID, Origin: "origin-2", At: fetchEpoch.Add(time.Second), Names: []string{"a", "c"},
		Missing: []exec.MissingCredential{{Name: "a", Reason: exec.MissingAbsent}, {Name: "c", Reason: exec.MissingUnavailable}},
	}
	first := mustInsertFetch(t, ctx, db, ok)
	second := mustInsertFetch(t, ctx, db, bad)
	otherFirst := mustInsertFetch(t, ctx, db, Fetch{Command: other.ID, Project: project, Origin: "origin-1", At: fetchEpoch, Names: []string{"x"}, OK: true})
	if first.Seq != 1 || second.Seq != 2 || otherFirst.Seq != 1 {
		t.Errorf("seqs = %d, %d, %d; want 1, 2, 1", first.Seq, second.Seq, otherFirst.Seq)
	}
	if first.Project != project || second.Project != project || otherFirst.Project != "" {
		t.Errorf("projects = %q, %q, %q; want the sandboxes' %q, %q, %q", first.Project, second.Project, otherFirst.Project, project, project, "")
	}

	got, err := Fetches(ctx, db, []ids.CommandID{cmd.ID, other.ID})
	if err != nil {
		t.Fatal(err)
	}
	list := got[cmd.ID]
	if len(list) != 2 || list[0].Seq != 1 || list[1].Seq != 2 {
		t.Fatalf("Fetches = %+v, want the two records in Seq order", list)
	}
	if list[0].Project != project || list[1].Project != project {
		t.Errorf("stored projects = %q, %q; want the sandbox's %q", list[0].Project, list[1].Project, project)
	}
	if l := got[other.ID]; len(l) != 1 || l[0].Project != "" {
		t.Errorf("record of the service-level command = %+v, want one without a project", l)
	}
	if !reflect.DeepEqual(list[0].Names, ok.Names) || !list[0].OK || len(list[0].Missing) != 0 || list[0].Origin != "origin-1" || !list[0].At.Equal(ok.At) {
		t.Errorf("successful taking = %+v, want names %v, no missing items", list[0], ok.Names)
	}
	if list[1].OK || !reflect.DeepEqual(list[1].Missing, bad.Missing) || !reflect.DeepEqual(list[1].Names, bad.Names) || !list[1].At.Equal(bad.At) {
		t.Errorf("failed taking = %+v, want missing %v", list[1], bad.Missing)
	}

	_, err = InsertFetch(ctx, db, Fetch{Command: ids.New[ids.CommandID](), At: fetchEpoch, OK: true})
	if !errors.Is(err, exec.ErrNoSuchCommand) {
		t.Errorf("InsertFetch for an unknown command: error %v, want exec.ErrNoSuchCommand", err)
	}
}

func TestFetchesSurviveCommandDeletion(t *testing.T) {
	tn := openTenants(t)
	ctx, db := tn.first, tn.db
	project := ids.New[ids.ProjectID]()
	sb := runningSandbox(t, ctx, db, "sb", project)
	gone := mustInsertCommand(t, ctx, db, newTestCommand("gone", sb.ID, exec.CommandStarting))
	kept := mustInsertCommand(t, ctx, db, newTestCommand("kept", sb.ID, exec.CommandStarting))
	none := mustInsertCommand(t, ctx, db, newTestCommand("none", sb.ID, exec.CommandStarting))
	missing := []exec.MissingCredential{{Name: "token", Reason: exec.MissingAbsent}}
	mustInsertFetch(t, ctx, db, Fetch{Command: gone.ID, Origin: "origin-1", At: fetchEpoch, Names: []string{"token"}, Missing: missing})
	mustInsertFetch(t, ctx, db, Fetch{Command: kept.ID, Origin: "origin-1", At: fetchEpoch, Names: []string{"token"}, OK: true})

	if err := DeleteCommand(ctx, db, gone.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := GetCommand(ctx, db, gone.ID); !errors.Is(err, exec.ErrNoSuchCommand) {
		t.Fatalf("GetCommand after delete: error %v, want exec.ErrNoSuchCommand", err)
	}

	got, err := Fetches(ctx, db, []ids.CommandID{gone.ID, kept.ID, none.ID})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Errorf("Fetches keys = %d, want 2 (the command without records is absent): %+v", len(got), got)
	}
	if _, present := got[none.ID]; present {
		t.Errorf("command without records is in the map")
	}
	if l := got[gone.ID]; len(l) != 1 || l[0].OK || !reflect.DeepEqual(l[0].Missing, missing) || l[0].Origin != "origin-1" || l[0].Project != project {
		t.Errorf("record of the deleted command = %+v, want the missing token and project %q", l, project)
	}
	if l := got[kept.ID]; len(l) != 1 || !l[0].OK || l[0].Project != project {
		t.Errorf("record of the kept command = %+v, want project %q", l, project)
	}
	if got, err := Fetches(ctx, db, nil); err != nil || len(got) != 0 {
		t.Errorf("Fetches(nil) = %+v, %v; want empty", got, err)
	}
}

func TestFetchTenantScoped(t *testing.T) {
	tn := openTenants(t)
	sb := runningSandbox(t, tn.first, tn.db, "sb", ids.New[ids.ProjectID]())
	cmd := mustInsertCommand(t, tn.first, tn.db, newTestCommand("cmd", sb.ID, exec.CommandStarting))
	mustInsertFetch(t, tn.first, tn.db, Fetch{Command: cmd.ID, Origin: "origin-1", At: fetchEpoch, OK: true})

	if _, err := InsertFetch(tn.second, tn.db, Fetch{Command: cmd.ID, At: fetchEpoch, OK: true}); !errors.Is(err, exec.ErrNoSuchCommand) {
		t.Errorf("InsertFetch for the other tenant's command: error %v, want exec.ErrNoSuchCommand", err)
	}
	if got, err := Fetches(tn.second, tn.db, []ids.CommandID{cmd.ID}); err != nil || len(got) != 0 {
		t.Errorf("Fetches in the other tenant = %+v, %v; want none", got, err)
	}
	if got, err := Fetches(tn.first, tn.db, []ids.CommandID{cmd.ID}); err != nil || len(got[cmd.ID]) != 1 {
		t.Errorf("Fetches in the own tenant = %+v, %v; want one record", got, err)
	}
}
