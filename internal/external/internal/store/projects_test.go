package store

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

const testForge = "https://github.com"

var (
	base        = time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	errRollback = errors.New("roll back")
)

// openStore returns a fixture and a Store over its database.
func openStore(t *testing.T) (*Store, fixture) {
	t.Helper()
	f := newFixture(t)
	return New(f.db), f
}

// registration is the arguments of one SavePending call.
type registration struct {
	id     ids.ProjectID
	name   string
	remote string
	repoID string
	branch string
	isNew  bool
}

// firstRegistration returns a first registration under a fresh id of the
// repository repoID whose path is name.
func firstRegistration(name, repoID string) registration {
	return registration{
		id:     ids.New[ids.ProjectID](),
		name:   name,
		remote: "https://github.com/" + name + ".git",
		repoID: repoID,
		branch: "main",
		isNew:  true,
	}
}

// update returns an update of the project r created.
func (r registration) update() registration {
	r.isNew = false
	return r
}

func (r registration) root() string      { return "/srv/" + string(r.id) }
func (r registration) memoryDir() string { return "/var/lib/memory/" + string(r.id) }

func (r registration) repo() forge.RepoInfo {
	return forge.RepoInfo{ID: r.repoID, Path: r.name, DefaultBranch: r.branch}
}

// want is the project r shows, as a first registration not yet confirmed when
// pending is true.
func (r registration) want(pending bool) external.Project {
	return external.Project{
		ID: r.id, Name: r.name, Root: r.root(), MemoryDir: r.memoryDir(), DefaultBranch: r.branch, Pending: pending,
	}
}

func (r registration) save(t *testing.T, s *Store, ctx context.Context, at time.Time) {
	t.Helper()
	p := external.Project{ID: r.id, Name: r.name, Root: r.root(), MemoryDir: r.memoryDir(), DefaultBranch: r.branch}
	if err := s.SavePending(ctx, p, r.remote, testForge, r.repo(), r.isNew, at); err != nil {
		t.Fatalf("SavePending %s: %v", r.name, err)
	}
}

func mustConfirm(t *testing.T, s *Store, ctx context.Context, id ids.ProjectID, at time.Time) bool {
	t.Helper()
	changed, err := s.Confirm(ctx, id, at)
	if err != nil {
		t.Fatalf("Confirm %s: %v", id, err)
	}
	return changed
}

// confirmed saves r as a first registration at at and confirms it at the same
// instant.
func (r registration) confirmed(t *testing.T, s *Store, ctx context.Context, at time.Time) registration {
	t.Helper()
	r.save(t, s, ctx, at)
	mustConfirm(t, s, ctx, r.id, at)
	return r
}

// rowsOf reads every row of type R of the tenant in ctx, in the order given.
func rowsOf[R any](t *testing.T, f fixture, ctx context.Context, order string) []R {
	t.Helper()
	var rows []R
	if err := f.db.DB().WithContext(ctx).Order(order).Find(&rows).Error; err != nil {
		t.Fatalf("read %T: %v", rows, err)
	}
	for i := range rows {
		inUTC(reflect.ValueOf(&rows[i]).Elem())
	}
	return rows
}

func projectRow(t *testing.T, f fixture, ctx context.Context, id ids.ProjectID) ProjectRow {
	t.Helper()
	for _, row := range rowsOf[ProjectRow](t, f, ctx, "id") {
		if row.ID == string(id) {
			return row
		}
	}
	t.Fatalf("no project row %s", id)
	return ProjectRow{}
}

func pendingIDs(t *testing.T, f fixture, ctx context.Context) []string {
	t.Helper()
	var list []string
	for _, row := range rowsOf[PendingRegistrationRow](t, f, ctx, "project_id") {
		list = append(list, row.ProjectID)
	}
	return list
}

func sortedIDs(list ...ids.ProjectID) []string {
	out := make([]string, len(list))
	for i, id := range list {
		out[i] = string(id)
	}
	slices.Sort(out)
	return out
}

func wantProject(t *testing.T, what string, got external.Project, err error, want external.Project) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
	if got != want {
		t.Errorf("%s = %+v, want %+v", what, got, want)
	}
}

func wantNotFound(t *testing.T, what string, err error) {
	t.Helper()
	if !errors.Is(err, external.ErrProjectNotFound) {
		t.Errorf("%s: error %v, want ErrProjectNotFound", what, err)
	}
}

// TestPendingReplacesSameRepository checks that a pending registration
// replaces the one of the same repository and the one under the same id, and
// only those, within the tenant.
func TestPendingReplacesSameRepository(t *testing.T) {
	s, f := openStore(t)
	other := enter(t, tenantB)

	first := firstRegistration("acme/deepflow", "R_1")
	first.save(t, s, f.ctx, base)
	elsewhere := firstRegistration("acme/deepflow", "R_1")
	elsewhere.save(t, s, other, base)

	second := firstRegistration("acme/deepflow", "R_1")
	second.remote = "git@github.com:acme/deepflow.git"
	second.save(t, s, f.ctx, base.Add(time.Minute))
	_, err := s.Project(f.ctx, nil, first.id)
	wantNotFound(t, "the replaced registration", err)
	got, err := s.Project(f.ctx, nil, second.id)
	wantProject(t, "the replacing registration", got, err, second.want(true))
	remote, err := s.RemoteURL(f.ctx, nil, second.id)
	if err != nil || remote != second.remote {
		t.Errorf("RemoteURL = %q, %v; want %q", remote, err, second.remote)
	}
	got, err = s.Project(other, nil, elsewhere.id)
	wantProject(t, "the other tenant's registration of the repository", got, err, elsewhere.want(true))

	sameID := firstRegistration("acme/speed", "R_2")
	sameID.id = second.id
	sameID.save(t, s, f.ctx, base.Add(2*time.Minute))
	rows := rowsOf[PendingRegistrationRow](t, f, f.ctx, "project_id")
	if len(rows) != 1 || rows[0].ProjectID != string(second.id) || rows[0].RepoID != "R_2" {
		t.Errorf("pending after a registration under the same id = %+v, want one of R_2", rows)
	}

	unrelated := firstRegistration("acme/train", "R_3")
	unrelated.save(t, s, f.ctx, base.Add(3*time.Minute))
	if got, want := pendingIDs(t, f, f.ctx), sortedIDs(second.id, unrelated.id); !slices.Equal(got, want) {
		t.Errorf("pending ids = %v, want %v", got, want)
	}
	if got := pendingIDs(t, f, other); !slices.Equal(got, sortedIDs(elsewhere.id)) {
		t.Errorf("the other tenant's pending ids = %v, want [%s]", got, elsewhere.id)
	}
}

// TestConfirmNewAndUpdate checks that confirming a first registration creates
// the project and confirming an update changes its name, repository path,
// remote and default branch and keeps the rest.
func TestConfirmNewAndUpdate(t *testing.T) {
	s, f := openStore(t)
	confirmedAt := base.Add(time.Minute)

	reg := firstRegistration("acme/deepflow", "R_1")
	reg.save(t, s, f.ctx, base)
	if !mustConfirm(t, s, f.ctx, reg.id, confirmedAt) {
		t.Error("Confirm of a first registration = false, want true")
	}
	got, err := s.Project(f.ctx, nil, reg.id)
	wantProject(t, "the new project", got, err, reg.want(false))
	got, err = s.ProjectByRepo(f.ctx, testForge, "R_1")
	wantProject(t, "ProjectByRepo", got, err, reg.want(false))
	want := ProjectRow{
		ID: string(reg.id), Name: reg.name, Root: reg.root(), MemoryDir: reg.memoryDir(), RemoteURL: reg.remote,
		ForgeURL: testForge, RepoID: "R_1", RepoPath: reg.name, DefaultBranch: "main",
		RegisteredAt: base, ConfirmedAt: confirmedAt,
	}
	want.TenantID = tenantA
	if row := projectRow(t, f, f.ctx, reg.id); row != want {
		t.Errorf("project row\n got %+v\nwant %+v", row, want)
	}
	if left := pendingIDs(t, f, f.ctx); len(left) != 0 {
		t.Errorf("pending after Confirm = %v, want none", left)
	}

	if err = s.SetInterval(f.ctx, reg.id, 2*time.Minute); err != nil {
		t.Fatalf("SetInterval: %v", err)
	}
	upd := reg.update()
	upd.name, upd.remote, upd.branch = "acme/flow", "git@github.com:acme/flow.git", "trunk"
	upd.save(t, s, f.ctx, base.Add(time.Hour))
	got, err = s.Project(f.ctx, nil, reg.id)
	wantProject(t, "the project before the update is confirmed", got, err, reg.want(false))
	if !mustConfirm(t, s, f.ctx, reg.id, base.Add(2*time.Hour)) {
		t.Error("Confirm of an update = false, want true")
	}
	got, err = s.Project(f.ctx, nil, reg.id)
	wantProject(t, "the updated project", got, err, upd.want(false))
	got, err = s.ProjectByRepo(f.ctx, testForge, "R_1")
	wantProject(t, "ProjectByRepo after the update", got, err, upd.want(false))
	want.Name, want.RepoPath, want.RemoteURL, want.DefaultBranch = upd.name, upd.name, upd.remote, upd.branch
	want.RegisteredAt, want.ObserveInterval = base.Add(time.Hour), 2*time.Minute
	if row := projectRow(t, f, f.ctx, reg.id); row != want {
		t.Errorf("project row after the update\n got %+v\nwant %+v", row, want)
	}
	if left := pendingIDs(t, f, f.ctx); len(left) != 0 {
		t.Errorf("pending after confirming the update = %v, want none", left)
	}

	_, err = s.ProjectByRepo(f.ctx, testForge, "R_9")
	wantNotFound(t, "ProjectByRepo of an unknown repository", err)
	pending := firstRegistration("acme/speed", "R_2")
	pending.save(t, s, f.ctx, base)
	_, err = s.ProjectByRepo(f.ctx, testForge, "R_2")
	wantNotFound(t, "ProjectByRepo of a first registration not yet confirmed", err)
	_, err = s.ProjectByRepo(enter(t, tenantB), testForge, "R_1")
	wantNotFound(t, "ProjectByRepo in another tenant", err)
}

// TestConfirmBumpsOnlyOnChange checks that ProjectsChanged grows after the
// commit of a Confirm that changed the projects, and after nothing else.
func TestConfirmBumpsOnlyOnChange(t *testing.T) {
	s, f := openStore(t)
	seq := s.ProjectsChanged()
	reg := firstRegistration("acme/deepflow", "R_1")
	reg.save(t, s, f.ctx, base)
	if n := seq.ChangeSeq(); n != 0 {
		t.Fatalf("sequence after SavePending = %d, want 0", n)
	}

	woke := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(f.ctx, 30*time.Second)
		defer cancel()
		if _, err := seq.WaitChange(ctx, 0); err != nil {
			woke <- err
			return
		}
		p, err := s.Project(f.ctx, nil, reg.id)
		if err == nil && p.Pending {
			err = errors.New("the waiter woke before the confirmation committed")
		}
		woke <- err
	}()
	if !mustConfirm(t, s, f.ctx, reg.id, base) {
		t.Fatal("Confirm of a first registration = false, want true")
	}
	if err := <-woke; err != nil {
		t.Fatalf("waiter: %v", err)
	}
	if n := seq.ChangeSeq(); n != 1 {
		t.Fatalf("sequence after Confirm = %d, want 1", n)
	}

	if mustConfirm(t, s, f.ctx, reg.id, base.Add(time.Minute)) {
		t.Error("second Confirm = true, want false")
	}
	same := reg.update()
	same.save(t, s, f.ctx, base.Add(time.Hour))
	if mustConfirm(t, s, f.ctx, reg.id, base.Add(time.Hour)) {
		t.Error("Confirm of an update that changes nothing = true, want false")
	}
	if left := pendingIDs(t, f, f.ctx); len(left) != 0 {
		t.Errorf("pending after confirming an unchanged update = %v, want none", left)
	}
	if row := projectRow(t, f, f.ctx, reg.id); !row.RegisteredAt.Equal(base) {
		t.Errorf("RegisteredAt after an unchanged update = %v, want %v", row.RegisteredAt, base)
	}

	renamed := reg.update()
	renamed.name = "acme/flow"
	renamed.save(t, s, f.ctx, base.Add(2*time.Hour))
	if err := s.DeletePending(f.ctx, reg.id); err != nil {
		t.Fatalf("DeletePending: %v", err)
	}
	got, err := s.Project(f.ctx, nil, reg.id)
	wantProject(t, "the project after its update was withdrawn", got, err, reg.want(false))
	if err := s.DeletePending(f.ctx, reg.id); err != nil {
		t.Errorf("DeletePending with nothing pending: %v", err)
	}
	if err := s.SetInterval(f.ctx, reg.id, time.Minute); err != nil {
		t.Fatalf("SetInterval: %v", err)
	}
	firstRegistration("acme/speed", "R_2").save(t, s, f.ctx, base)
	if err := s.DeleteAllPending(f.ctx); err != nil {
		t.Fatalf("DeleteAllPending: %v", err)
	}
	if n := seq.ChangeSeq(); n != 1 {
		t.Errorf("sequence after confirmations that changed nothing and other writes = %d, want 1", n)
	}
}

// TestConfirmUnknown checks that Confirm with neither a pending registration
// nor a project under the id gives ErrProjectNotFound and changes nothing.
func TestConfirmUnknown(t *testing.T) {
	s, f := openStore(t)
	other := enter(t, tenantB)

	changed, err := s.Confirm(f.ctx, ids.New[ids.ProjectID](), base)
	wantNotFound(t, "Confirm of an unknown id", err)
	if changed {
		t.Error("Confirm of an unknown id = true")
	}

	elsewhere := firstRegistration("acme/deepflow", "R_1")
	elsewhere.save(t, s, other, base)
	_, err = s.Confirm(f.ctx, elsewhere.id, base)
	wantNotFound(t, "Confirm of another tenant's registration", err)
	if got := pendingIDs(t, f, other); !slices.Equal(got, sortedIDs(elsewhere.id)) {
		t.Errorf("the other tenant's pending ids = %v, want [%s]", got, elsewhere.id)
	}

	orphan := firstRegistration("acme/speed", "R_2").update()
	orphan.save(t, s, f.ctx, base)
	_, err = s.Confirm(f.ctx, orphan.id, base)
	wantNotFound(t, "Confirm of an update whose project does not exist", err)
	if got := pendingIDs(t, f, f.ctx); !slices.Equal(got, sortedIDs(orphan.id)) {
		t.Errorf("pending ids after the refused update = %v, want [%s]", got, orphan.id)
	}
	if rows := rowsOf[ProjectRow](t, f, f.ctx, "id"); len(rows) != 0 {
		t.Errorf("projects = %+v, want none", rows)
	}
	if n := s.ProjectsChanged().ChangeSeq(); n != 0 {
		t.Errorf("sequence = %d, want 0", n)
	}
}

// TestConfirmRefusesSecondProjectForRepository checks that a first
// registration of a repository that already has a project cannot be confirmed
// and that the failed Confirm leaves both tables and ProjectsChanged as they
// were.
func TestConfirmRefusesSecondProjectForRepository(t *testing.T) {
	s, f := openStore(t)
	existing := firstRegistration("acme/deepflow", "R_1").confirmed(t, s, f.ctx, base)
	second := firstRegistration("acme/deepflow", "R_1")
	second.save(t, s, f.ctx, base.Add(time.Minute))

	projectsBefore := rowsOf[ProjectRow](t, f, f.ctx, "id")
	pendingBefore := rowsOf[PendingRegistrationRow](t, f, f.ctx, "project_id")
	seqBefore := s.ProjectsChanged().ChangeSeq()

	changed, err := s.Confirm(f.ctx, second.id, base.Add(2*time.Minute))
	if err == nil || changed {
		t.Fatalf("Confirm of a second project for the repository = %v, %v; want an error", changed, err)
	}
	if errors.Is(err, external.ErrProjectNotFound) {
		t.Errorf("Confirm error %v matches ErrProjectNotFound", err)
	}
	if got := rowsOf[ProjectRow](t, f, f.ctx, "id"); !reflect.DeepEqual(got, projectsBefore) {
		t.Errorf("projects after the refusal\n got %+v\nwant %+v", got, projectsBefore)
	}
	if got := rowsOf[PendingRegistrationRow](t, f, f.ctx, "project_id"); !reflect.DeepEqual(got, pendingBefore) {
		t.Errorf("pending after the refusal\n got %+v\nwant %+v", got, pendingBefore)
	}
	if n := s.ProjectsChanged().ChangeSeq(); n != seqBefore {
		t.Errorf("sequence after the refusal = %d, want %d", n, seqBefore)
	}
	got, err := s.ProjectByRepo(f.ctx, testForge, "R_1")
	wantProject(t, "ProjectByRepo after the refusal", got, err, existing.want(false))
}

// TestProjectQueriesVisibility checks which projects the queries see: a first
// registration not yet confirmed by id only, no pending update, confirmed
// projects by name in order, only the tenant's, and rows of the caller's
// transaction.
func TestProjectQueriesVisibility(t *testing.T) {
	s, f := openStore(t)
	other := enter(t, tenantB)

	beta := firstRegistration("acme/beta", "R_1").confirmed(t, s, f.ctx, base)
	alpha := firstRegistration("acme/alpha", "R_2").confirmed(t, s, f.ctx, base.Add(time.Minute))
	dupOld := firstRegistration("acme/dup", "R_3").confirmed(t, s, f.ctx, base.Add(2*time.Minute))
	// In a zone behind UTC the later confirmation reads as an earlier clock
	// time, which the ordering must not follow.
	behindUTC := base.Add(3 * time.Minute).In(time.FixedZone("EST", -5*3600))
	dupNew := firstRegistration("acme/dup", "R_4").confirmed(t, s, f.ctx, behindUTC)
	pending := firstRegistration("acme/new", "R_5")
	pending.save(t, s, f.ctx, base)
	renamed := alpha.update()
	renamed.name = "acme/renamed"
	renamed.save(t, s, f.ctx, base.Add(time.Hour))
	elsewhere := firstRegistration("acme/other", "R_6").confirmed(t, s, other, base)

	got, err := s.Project(f.ctx, nil, pending.id)
	wantProject(t, "Project of a first registration", got, err, pending.want(true))
	got, err = s.Project(f.ctx, nil, alpha.id)
	wantProject(t, "Project with a pending update", got, err, alpha.want(false))
	_, err = s.ProjectByName(f.ctx, nil, pending.name)
	wantNotFound(t, "ProjectByName of a first registration", err)
	_, err = s.ProjectByName(f.ctx, nil, renamed.name)
	wantNotFound(t, "ProjectByName of a pending update's name", err)
	got, err = s.ProjectByName(f.ctx, nil, alpha.name)
	wantProject(t, "ProjectByName", got, err, alpha.want(false))
	got, err = s.ProjectByName(f.ctx, nil, "acme/dup")
	wantProject(t, "ProjectByName of a shared name", got, err, dupNew.want(false))

	list, err := s.ListProjects(f.ctx, nil)
	if err != nil {
		t.Fatalf("ListProjects: %v", err)
	}
	var names []string
	var listed []ids.ProjectID
	for _, p := range list {
		names = append(names, p.Name)
		listed = append(listed, p.ID)
		if p.Pending {
			t.Errorf("ListProjects lists %s as pending", p.ID)
		}
	}
	if want := []string{"acme/alpha", "acme/beta", "acme/dup", "acme/dup"}; !slices.Equal(names, want) {
		t.Errorf("ListProjects names = %v, want %v", names, want)
	}
	if got, want := sortedIDs(listed...), sortedIDs(alpha.id, beta.id, dupOld.id, dupNew.id); !slices.Equal(got, want) {
		t.Errorf("ListProjects ids = %v, want %v", got, want)
	}

	_, err = s.Project(f.ctx, nil, elsewhere.id)
	wantNotFound(t, "Project of another tenant's project", err)
	_, err = s.ProjectByName(f.ctx, nil, elsewhere.name)
	wantNotFound(t, "ProjectByName of another tenant's project", err)
	list, err = s.ListProjects(other, nil)
	if err != nil || len(list) != 1 || list[0] != elsewhere.want(false) {
		t.Errorf("ListProjects of the other tenant = %+v, %v; want only %s", list, err, elsewhere.name)
	}

	inTx := ProjectRow{
		ID: string(ids.New[ids.ProjectID]()), Name: "acme/intx", Root: "/srv/intx", MemoryDir: "/var/lib/memory/intx",
		RemoteURL: "https://github.com/acme/intx.git", ForgeURL: testForge, RepoID: "R_7", RepoPath: "acme/intx",
		DefaultBranch: "main", RegisteredAt: base, ConfirmedAt: base,
	}
	wantInTx := external.Project{
		ID: ids.ProjectID(inTx.ID), Name: inTx.Name, Root: inTx.Root, MemoryDir: inTx.MemoryDir, DefaultBranch: "main",
	}
	err = db.Transact(f.ctx, f.db.DB(), func(ctx context.Context, tx *gorm.DB) error {
		if createErr := tx.Create(&inTx).Error; createErr != nil {
			return createErr
		}
		inGot, inErr := s.Project(ctx, tx, wantInTx.ID)
		wantProject(t, "Project in the caller's transaction", inGot, inErr, wantInTx)
		inGot, inErr = s.ProjectByName(ctx, tx, inTx.Name)
		wantProject(t, "ProjectByName in the caller's transaction", inGot, inErr, wantInTx)
		inList, inErr := s.ListProjects(ctx, tx)
		if inErr != nil || len(inList) != 5 {
			t.Errorf("ListProjects in the caller's transaction = %d projects, %v; want 5", len(inList), inErr)
		}
		return errRollback
	})
	if !errors.Is(err, errRollback) {
		t.Fatalf("caller's transaction: %v", err)
	}
	_, err = s.Project(f.ctx, nil, wantInTx.ID)
	wantNotFound(t, "Project after the caller's transaction rolled back", err)
	_, err = s.Project(f.ctx, f.db.DB(), alpha.id)
	if !errors.Is(err, dbtx.ErrNotTransaction) {
		t.Errorf("Project with a handle outside a transaction: error %v, want dbtx.ErrNotTransaction", err)
	}
}

// TestListWithPending checks that ListWithPending gives the confirmed projects
// and the first registrations not yet confirmed, not pending updates or other
// tenants' entries, and reads in the caller's transaction.
func TestListWithPending(t *testing.T) {
	s, f := openStore(t)
	other := enter(t, tenantB)

	project := firstRegistration("acme/deepflow", "R_1").confirmed(t, s, f.ctx, base)
	upd := project.update()
	upd.name = "acme/flow"
	upd.save(t, s, f.ctx, base.Add(time.Hour))
	pending := firstRegistration("acme/speed", "R_2")
	pending.save(t, s, f.ctx, base)
	firstRegistration("acme/other", "R_3").save(t, s, other, base)

	byID := func(list []external.Project) map[ids.ProjectID]external.Project {
		m := make(map[ids.ProjectID]external.Project, len(list))
		for _, p := range list {
			if _, dup := m[p.ID]; dup {
				t.Errorf("ListWithPending lists %s twice", p.ID)
			}
			m[p.ID] = p
		}
		return m
	}
	list, err := s.ListWithPending(f.ctx, nil)
	if err != nil {
		t.Fatalf("ListWithPending: %v", err)
	}
	want := map[ids.ProjectID]external.Project{project.id: project.want(false), pending.id: pending.want(true)}
	if got := byID(list); !reflect.DeepEqual(got, want) {
		t.Errorf("ListWithPending\n got %+v\nwant %+v", got, want)
	}

	inTx := PendingRegistrationRow{
		ProjectID: string(ids.New[ids.ProjectID]()), Name: "acme/intx", Root: "/srv/intx", MemoryDir: "/m/intx",
		RemoteURL: "https://github.com/acme/intx.git", ForgeURL: testForge, RepoID: "R_4", RepoPath: "acme/intx",
		DefaultBranch: "main", IsNew: true, CreatedAt: base,
	}
	err = db.Transact(f.ctx, f.db.DB(), func(ctx context.Context, tx *gorm.DB) error {
		if createErr := tx.Create(&inTx).Error; createErr != nil {
			return createErr
		}
		inList, inErr := s.ListWithPending(ctx, tx)
		if inErr != nil {
			t.Errorf("ListWithPending in the caller's transaction: %v", inErr)
		} else if p, ok := byID(inList)[ids.ProjectID(inTx.ProjectID)]; !ok || !p.Pending || len(inList) != 3 {
			t.Errorf("ListWithPending in the caller's transaction = %+v; want 3 entries with %s pending", inList, inTx.ProjectID)
		}
		return errRollback
	})
	if !errors.Is(err, errRollback) {
		t.Fatalf("caller's transaction: %v", err)
	}
}

// TestSetIntervalPendingCarriedByConfirm checks that SetInterval sets a
// confirmed project's interval, or a first registration's, which Confirm
// carries into the new project, never a pending update's, and that it does
// not move ProjectsChanged.
func TestSetIntervalPendingCarriedByConfirm(t *testing.T) {
	s, f := openStore(t)
	other := enter(t, tenantB)

	reg := firstRegistration("acme/deepflow", "R_1")
	reg.save(t, s, f.ctx, base)
	if err := s.SetInterval(f.ctx, reg.id, 5*time.Minute); err != nil {
		t.Fatalf("SetInterval on a first registration: %v", err)
	}
	if n := s.ProjectsChanged().ChangeSeq(); n != 0 {
		t.Errorf("sequence after SetInterval = %d, want 0", n)
	}
	rows := rowsOf[PendingRegistrationRow](t, f, f.ctx, "project_id")
	if len(rows) != 1 || rows[0].ObserveInterval != 5*time.Minute {
		t.Fatalf("pending after SetInterval = %+v, want one with 5m", rows)
	}
	mustConfirm(t, s, f.ctx, reg.id, base)
	if got := projectRow(t, f, f.ctx, reg.id).ObserveInterval; got != 5*time.Minute {
		t.Errorf("interval carried by Confirm = %v, want 5m", got)
	}

	if err := s.SetInterval(f.ctx, reg.id, 7*time.Minute); err != nil {
		t.Fatalf("SetInterval on a project: %v", err)
	}
	if got := projectRow(t, f, f.ctx, reg.id).ObserveInterval; got != 7*time.Minute {
		t.Errorf("interval after SetInterval on the project = %v, want 7m", got)
	}
	if err := s.SetInterval(f.ctx, reg.id, 7*time.Minute); err != nil {
		t.Errorf("SetInterval to the interval the project has: %v", err)
	}

	upd := reg.update()
	upd.name = "acme/flow"
	upd.save(t, s, f.ctx, base.Add(time.Hour))
	seq := s.ProjectsChanged().ChangeSeq()
	if err := s.SetInterval(f.ctx, reg.id, 9*time.Minute); err != nil {
		t.Fatalf("SetInterval on a project with a pending update: %v", err)
	}
	if n := s.ProjectsChanged().ChangeSeq(); n != seq {
		t.Errorf("sequence after SetInterval = %d, want %d", n, seq)
	}
	rows = rowsOf[PendingRegistrationRow](t, f, f.ctx, "project_id")
	if len(rows) != 1 || rows[0].ObserveInterval != 0 {
		t.Errorf("pending update after SetInterval = %+v, want its interval 0", rows)
	}
	mustConfirm(t, s, f.ctx, reg.id, base.Add(time.Hour))
	if got := projectRow(t, f, f.ctx, reg.id).ObserveInterval; got != 9*time.Minute {
		t.Errorf("interval after confirming the update = %v, want 9m", got)
	}

	wantNotFound(t, "SetInterval of an unknown id", s.SetInterval(f.ctx, ids.New[ids.ProjectID](), time.Minute))
	elsewhere := firstRegistration("acme/speed", "R_2")
	elsewhere.save(t, s, other, base)
	wantNotFound(t, "SetInterval of another tenant's registration", s.SetInterval(f.ctx, elsewhere.id, time.Minute))
	if rows := rowsOf[PendingRegistrationRow](t, f, other, "project_id"); len(rows) != 1 || rows[0].ObserveInterval != 0 {
		t.Errorf("the other tenant's registration = %+v, want its interval 0", rows)
	}
}

// TestRemoteURLPendingAndConfirmed checks that RemoteURL and ProjectRepo give a
// first registration's remote and repository before confirmation and the
// confirmed ones after, a pending update's only once it is confirmed.
func TestRemoteURLPendingAndConfirmed(t *testing.T) {
	s, f := openStore(t)
	check := func(what string, id ids.ProjectID, want registration) {
		t.Helper()
		if remote, err := s.RemoteURL(f.ctx, nil, id); err != nil || remote != want.remote {
			t.Errorf("RemoteURL %s = %q, %v; want %q", what, remote, err, want.remote)
		}
		forgeURL, repo, err := s.ProjectRepo(f.ctx, nil, id)
		if err != nil || forgeURL != testForge || repo != want.repo() {
			t.Errorf("ProjectRepo %s = %q, %+v, %v; want %q, %+v", what, forgeURL, repo, err, testForge, want.repo())
		}
	}

	reg := firstRegistration("acme/deepflow", "R_1")
	reg.save(t, s, f.ctx, base)
	check("of a first registration", reg.id, reg)
	mustConfirm(t, s, f.ctx, reg.id, base)
	check("of the confirmed project", reg.id, reg)

	upd := reg.update()
	upd.name, upd.remote, upd.branch = "acme/flow", "git@github.com:acme/flow.git", "trunk"
	upd.save(t, s, f.ctx, base.Add(time.Hour))
	check("with a pending update", reg.id, reg)
	mustConfirm(t, s, f.ctx, reg.id, base.Add(time.Hour))
	check("after the update", reg.id, upd)

	unknown := ids.New[ids.ProjectID]()
	_, err := s.RemoteURL(f.ctx, nil, unknown)
	wantNotFound(t, "RemoteURL of an unknown id", err)
	_, _, err = s.ProjectRepo(f.ctx, nil, unknown)
	wantNotFound(t, "ProjectRepo of an unknown id", err)
	_, err = s.RemoteURL(enter(t, tenantB), nil, reg.id)
	wantNotFound(t, "RemoteURL in another tenant", err)
}

// TestDeleteAllPending checks that DeleteAllPending removes every pending
// registration of the tenant and nothing else.
func TestDeleteAllPending(t *testing.T) {
	s, f := openStore(t)
	other := enter(t, tenantB)

	project := firstRegistration("acme/deepflow", "R_1").confirmed(t, s, f.ctx, base)
	upd := project.update()
	upd.name = "acme/flow"
	upd.save(t, s, f.ctx, base.Add(time.Hour))
	firstRegistration("acme/speed", "R_2").save(t, s, f.ctx, base)
	elsewhere := firstRegistration("acme/other", "R_3")
	elsewhere.save(t, s, other, base)

	if err := s.DeleteAllPending(f.ctx); err != nil {
		t.Fatalf("DeleteAllPending: %v", err)
	}
	if left := pendingIDs(t, f, f.ctx); len(left) != 0 {
		t.Errorf("pending after DeleteAllPending = %v, want none", left)
	}
	got, err := s.Project(f.ctx, nil, project.id)
	wantProject(t, "the confirmed project", got, err, project.want(false))
	if got := pendingIDs(t, f, other); !slices.Equal(got, sortedIDs(elsewhere.id)) {
		t.Errorf("the other tenant's pending ids = %v, want [%s]", got, elsewhere.id)
	}
	if err := s.DeleteAllPending(f.ctx); err != nil {
		t.Errorf("DeleteAllPending with nothing pending: %v", err)
	}
	if n := s.ProjectsChanged().ChangeSeq(); n != 1 {
		t.Errorf("sequence = %d, want 1 (the first confirmation)", n)
	}
}
