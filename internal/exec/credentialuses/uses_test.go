package credentialuses

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/audit"
	"github.com/vislake/speed/pkg/audit/journal"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/store"
	"github.com/wangzw/deepflow/internal/exec/migrations"
)

var listEpoch = time.Date(2027, 1, 1, 8, 0, 0, 0, time.UTC)

// listFixture is exec's tables and speed's audit journal, each on a database of its own with speed's
// tenant plugin installed, and a Uses reading both.
type listFixture struct {
	db    *gorm.DB
	audit auditFixture
	uses  *Uses
}

// openList opens a listFixture whose Uses reads the known_hosts file at knownHosts.
func openList(t *testing.T, knownHosts string) listFixture {
	t.Helper()
	tables := core.Module{Name: "exec-tables", Resources: []any{db.Migrations{FS: migrations.FS}}}
	handle := dbtest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true, Log: t}, catalog.Module(), tables).DB()
	f := listFixture{db: handle, audit: openAudit(t)}
	uses, err := New(Config{DB: handle, Audit: f.audit.reader, KnownHosts: knownHosts})
	if err != nil {
		t.Fatal(err)
	}
	f.uses = uses
	return f
}

// sandbox records a sandbox in ctx's tenant that the sandbox module gave the backend ids in order.
func (f listFixture) sandbox(t *testing.T, ctx context.Context, backends ...string) ids.SandboxID {
	t.Helper()
	id := ids.New[ids.SandboxID]()
	_, _, err := store.CreateSandbox(ctx, f.db, store.Sandbox{
		ID:          id,
		Key:         ids.IdempotencyKey("key-" + id),
		Project:     ids.New[ids.ProjectID](),
		Kind:        exec.KindSession,
		Declaration: exec.Declaration{Image: "image:1"},
		CreatedAt:   listEpoch,
	})
	if err != nil {
		t.Fatalf("create sandbox: %v", err)
	}
	for i, b := range backends {
		if err := store.SetBackend(ctx, f.db, id, b, listEpoch.Add(time.Duration(i)*time.Minute)); err != nil {
			t.Fatalf("set backend id %q: %v", b, err)
		}
	}
	return id
}

func (f listFixture) list(t *testing.T, ctx context.Context, sandbox ids.SandboxID, q exec.UseQuery) exec.UsePage {
	t.Helper()
	page, err := f.uses.List(ctx, sandbox, q)
	if err != nil {
		t.Fatalf("List(%+v): %v", q, err)
	}
	return page
}

// listAll follows Next from q to the last page and returns every use read. It fails the test on an
// empty page that is not the last one and on a page longer than a positive q.Limit.
func (f listFixture) listAll(t *testing.T, ctx context.Context, sandbox ids.SandboxID, q exec.UseQuery) []exec.CredentialUse {
	t.Helper()
	var all []exec.CredentialUse
	for {
		page := f.list(t, ctx, sandbox, q)
		if len(page.Uses) == 0 && page.Next != "" {
			t.Fatalf("an empty page with Next %q", page.Next)
		}
		if q.Limit > 0 && len(page.Uses) > q.Limit {
			t.Fatalf("a page of %d uses, Limit %d", len(page.Uses), q.Limit)
		}
		all = append(all, page.Uses...)
		if page.Next == "" {
			return all
		}
		q.Cursor = page.Next
	}
}

// withoutTimes checks that the uses are newest first with UTC times and returns them with At cleared.
func withoutTimes(t *testing.T, uses []exec.CredentialUse) []exec.CredentialUse {
	t.Helper()
	out := slices.Clone(uses)
	for i, u := range uses {
		if u.At.Location() != time.UTC {
			t.Fatalf("use %d: At %v is not UTC", i, u.At)
		}
		if i > 0 && u.At.After(uses[i-1].At) {
			t.Fatalf("use %d at %v is newer than use %d at %v", i, u.At, i-1, uses[i-1].At)
		}
		out[i].At = time.Time{}
	}
	return out
}

func tokenEntry(backend, host string) audit.Entry {
	return tokenRow{backend: backend, outcome: "success", host: host}.entry()
}

func signatureEntry(backend, key string) audit.Entry {
	return signatureRow{backend: backend, outcome: "success", result: "ok", key: key}.entry()
}

// objectSignatureEntry is signatureEntry's row naming the sandbox as its object.
func objectSignatureEntry(backend, key string) audit.Entry {
	return signatureRow{backend: backend, outcome: "success", result: "ok", key: key, byObject: true}.entry()
}

func wantToken(backend, host string) exec.CredentialUse {
	return exec.CredentialUse{Kind: exec.UseToken, BackendID: backend, Host: host, Outcome: exec.UseSucceeded}
}

func wantSignature(backend, key string) exec.CredentialUse {
	return exec.CredentialUse{Kind: exec.UseSignature, BackendID: backend, KeyFingerprint: key, Outcome: exec.UseSucceeded}
}

// TestListUsesOrder checks that a sandbox's token uses and signatures come in one list, newest first,
// without other sandboxes' or holders' rows, and that Since and Until bound both kinds.
func TestListUsesOrder(t *testing.T) {
	f := openList(t, "")
	ctx := tenanttest.Enter(t, t.Context(), "tenant-one")
	sandbox := f.sandbox(t, ctx, "sb-1")
	other := signatureRow{holderKind: "session", backend: "sb-1", outcome: "success", result: "ok", key: "k-session"}.entry()
	f.audit.record(t, ctx,
		tokenEntry("sb-1", "h1"),
		signatureEntry("sb-1", "k1"),
		tokenEntry("sb-2", "h-other"),
		signatureEntry("sb-1", "k2"),
		other,
		tokenEntry("sb-1", "h2"),
		signatureEntry("sb-2", "k-other"),
		signatureEntry("sb-1", "k3"),
	)

	page := f.list(t, ctx, sandbox, exec.UseQuery{})
	if page.Next != "" {
		t.Fatalf("Next %q on the only page", page.Next)
	}
	checkUses(t, withoutTimes(t, page.Uses), []exec.CredentialUse{
		wantSignature("sb-1", "k3"),
		wantToken("sb-1", "h2"),
		wantSignature("sb-1", "k2"),
		wantSignature("sb-1", "k1"),
		wantToken("sb-1", "h1"),
	})

	times := make([]time.Time, len(page.Uses))
	for i, u := range page.Uses {
		times[i] = u.At
	}
	bounded := f.listAll(t, ctx, sandbox, exec.UseQuery{Since: times[3], Until: times[1], Limit: 1})
	checkUses(t, withoutTimes(t, bounded), []exec.CredentialUse{
		wantSignature("sb-1", "k2"),
		wantSignature("sb-1", "k1"),
	})
}

// TestListUsesSSHAgentAnswers checks that a listing merging the credential helper's answers with the
// credential manager's signatures gives each use its kind: an ssh-agent answer, a signing request
// that ended at the helper, is a signature without fingerprints, paged or not.
func TestListUsesSSHAgentAnswers(t *testing.T) {
	f := openList(t, "")
	ctx := tenanttest.Enter(t, t.Context(), "tenant-one")
	sandbox := f.sandbox(t, ctx, "sb-1")
	f.audit.record(t, ctx,
		tokenRow{backend: "sb-1", outcome: "success", host: "git.example", aliases: "deploy"}.entry(),
		tokenRow{backend: "sb-1", outcome: "failed", protocol: "ssh-agent", aliases: "deploy,mirror", reason: "error,upstream"}.entry(),
		signatureRow{backend: "sb-1", outcome: "success", result: "ok", id: "cred-1", key: "SHA256:k1"}.entry(),
		tokenRow{backend: "sb-1", outcome: "no-credential", protocol: "ssh-agent"}.entry(),
		tokenRow{backend: "sb-1", outcome: "no-credential", host: "other.example", aliases: "deploy"}.entry(),
	)
	want := []exec.CredentialUse{
		{Kind: exec.UseToken, BackendID: "sb-1", Host: "other.example", Credential: "deploy", Outcome: exec.UseNoCredential},
		{Kind: exec.UseSignature, BackendID: "sb-1", Outcome: exec.UseNoCredential},
		{Kind: exec.UseSignature, BackendID: "sb-1", Credential: "cred-1", Outcome: exec.UseSucceeded, KeyFingerprint: "SHA256:k1"},
		{Kind: exec.UseSignature, BackendID: "sb-1", Credential: "deploy,mirror", Outcome: exec.UseFailed, Cause: "error,upstream"},
		{Kind: exec.UseToken, BackendID: "sb-1", Host: "git.example", Credential: "deploy", Outcome: exec.UseSucceeded},
	}
	checkUses(t, withoutTimes(t, f.list(t, ctx, sandbox, exec.UseQuery{}).Uses), want)
	checkUses(t, withoutTimes(t, f.listAll(t, ctx, sandbox, exec.UseQuery{Limit: 2})), want)
}

// TestListUsesBackendIDs checks that a rebuilt sandbox lists the rows of its old and new backend ids
// in one newest-first list, and that a backend id given to a sandbox twice lists its rows once.
func TestListUsesBackendIDs(t *testing.T) {
	f := openList(t, "")
	ctx := tenanttest.Enter(t, t.Context(), "tenant-one")
	rebuilt := f.sandbox(t, ctx, "sb-old", "sb-new")
	again := f.sandbox(t, ctx, "sb-a", "sb-b", "sb-a")
	f.audit.record(t, ctx,
		tokenEntry("sb-old", "h1"),
		signatureEntry("sb-a", "ka1"),
		signatureEntry("sb-old", "k1"),
		tokenEntry("sb-new", "h2"),
		tokenEntry("sb-other", "h-other"),
		tokenEntry("sb-b", "hb1"),
		signatureEntry("sb-new", "k2"),
		tokenEntry("sb-a", "ha2"),
		tokenEntry("sb-old", "h3"),
	)

	checkUses(t, withoutTimes(t, f.listAll(t, ctx, rebuilt, exec.UseQuery{})), []exec.CredentialUse{
		wantToken("sb-old", "h3"),
		wantSignature("sb-new", "k2"),
		wantToken("sb-new", "h2"),
		wantSignature("sb-old", "k1"),
		wantToken("sb-old", "h1"),
	})
	checkUses(t, withoutTimes(t, f.listAll(t, ctx, again, exec.UseQuery{})), []exec.CredentialUse{
		wantToken("sb-a", "ha2"),
		wantToken("sb-b", "hb1"),
		wantSignature("sb-a", "ka1"),
	})
}

// TestNoSignatureTwice checks that a rebuilt sandbox whose rows hold signatures with and without an
// object and token uses lists each use once, newest first, paged or not.
func TestNoSignatureTwice(t *testing.T) {
	f := openList(t, "")
	ctx := tenanttest.Enter(t, t.Context(), "tenant-one")
	sandbox := f.sandbox(t, ctx, "sb-old", "sb-new")
	f.audit.record(t, ctx,
		signatureEntry("sb-old", "k1"),
		tokenEntry("sb-old", "h1"),
		objectSignatureEntry("sb-old", "k2"),
		signatureEntry("sb-new", "k3"),
		objectSignatureEntry("sb-new", "k4"),
		tokenEntry("sb-new", "h2"),
		objectSignatureEntry("sb-new", "k5"),
	)
	want := []exec.CredentialUse{
		wantSignature("sb-new", "k5"),
		wantToken("sb-new", "h2"),
		wantSignature("sb-new", "k4"),
		wantSignature("sb-new", "k3"),
		wantSignature("sb-old", "k2"),
		wantToken("sb-old", "h1"),
		wantSignature("sb-old", "k1"),
	}
	checkUses(t, withoutTimes(t, f.list(t, ctx, sandbox, exec.UseQuery{}).Uses), want)
	for _, limit := range []int{1, 2, 3} {
		checkUses(t, withoutTimes(t, f.listAll(t, ctx, sandbox, exec.UseQuery{Limit: limit})), want)
	}
}

// TestListUsesManyBackendIDs checks that the rows of more backend ids than one query can name are
// read through Objects, at most journal.MaxObjects ids to a query and each id in one query of a read,
// the credential helper's answers and the signatures naming a sandbox as their object in one query,
// that signatures without an object are selected by their holder detail, and that rows of every
// batch come in one newest-first list, paged or not.
func TestListUsesManyBackendIDs(t *testing.T) {
	f := openList(t, "")
	ctx := tenanttest.Enter(t, t.Context(), "tenant-one")
	backends := make([]string, journal.MaxObjects+50)
	objects := make([]string, len(backends))
	for i := range backends {
		backends[i] = fmt.Sprintf("sb-%03d", i)
		objects[i] = sandboxKind + ":" + backends[i]
	}
	sandbox := f.sandbox(t, ctx, backends...)
	f.audit.record(t, ctx,
		tokenEntry("sb-000", "h0"),
		tokenEntry("sb-149", "h149"),
		signatureEntry("sb-120", "k120"),
		tokenEntry("sb-other", "h-other"),
		objectSignatureEntry("sb-010", "k10"),
		tokenEntry("sb-099", "h99"),
		objectSignatureEntry("sb-130", "k130"),
		tokenEntry("sb-100", "h100"),
	)
	want := []exec.CredentialUse{
		wantToken("sb-100", "h100"),
		wantSignature("sb-130", "k130"),
		wantToken("sb-099", "h99"),
		wantSignature("sb-010", "k10"),
		wantSignature("sb-120", "k120"),
		wantToken("sb-149", "h149"),
		wantToken("sb-000", "h0"),
	}

	reader := &recordingReader{reader: f.audit.reader}
	uses, err := New(Config{DB: f.db, Audit: reader})
	if err != nil {
		t.Fatal(err)
	}
	page, err := uses.List(ctx, sandbox, exec.UseQuery{})
	if err != nil {
		t.Fatal(err)
	}
	if page.Next != "" {
		t.Fatalf("Next %q on the only page", page.Next)
	}
	checkUses(t, withoutTimes(t, page.Uses), want)

	var named []string
	objectQueries := 0
	for _, q := range reader.queries {
		switch {
		case slices.Equal(q.Actions, []string{actionHelperAnswered, actionSignatureMade}):
			if q.Object != "" || len(q.Objects) == 0 || len(q.Objects) > journal.MaxObjects || len(q.Detail) != 0 {
				t.Fatalf("a query by object with Object %q, %d Objects and Detail %v, want Objects only, at most %d", q.Object, len(q.Objects), q.Detail, journal.MaxObjects)
			}
			objectQueries++
			named = append(named, q.Objects...)
		case slices.Equal(q.Actions, []string{actionSignatureMade}):
			if q.Object != "" || !slices.Equal(q.Objects, []string{""}) || q.Detail[detailHolderKind] != sandboxKind || !slices.Contains(backends, q.Detail[detailHolderID]) {
				t.Fatalf("a signature query %+v, want one selecting rows without an object of a backend id of the sandbox by its holder detail", q)
			}
		default:
			t.Fatalf("a query for actions %v", q.Actions)
		}
	}
	slices.Sort(named)
	if objectQueries != 2 || !slices.Equal(named, objects) {
		t.Fatalf("%d queries by object naming %d objects, want 2 naming each of the %d backend ids once", objectQueries, len(named), len(objects))
	}

	checkUses(t, withoutTimes(t, f.listAll(t, ctx, sandbox, exec.UseQuery{Limit: 1})), want)
}

// pagingReader serves the rows with ids n down to 1, the even ones to token queries and the odd ones
// to signature queries, a page at a time as speed's reader pages, and records the page sizes asked
// for. Its cursors are opaque words, each valid only for the selection of the query that was handed
// it; any other After is refused.
type pagingReader struct {
	n       uint64
	limits  []int
	cursors map[string]pagingCursor
}

type pagingCursor struct {
	selection string
	last      uint64
}

func (r *pagingReader) Query(_ context.Context, q journal.Query) ([]journal.Row, string, error) {
	r.limits = append(r.limits, q.Limit)
	selection := fmt.Sprint(q.Actions, q.Object, q.Objects, q.Detail, q.Since, q.Until)
	top := r.n
	if q.After != "" {
		c, ok := r.cursors[q.After]
		if !ok || c.selection != selection {
			return nil, "", fmt.Errorf("%w: cursor %q was not handed out for this query", journal.ErrInvalidQuery, q.After)
		}
		top = c.last - 1
	}
	limit := q.Limit
	switch {
	case limit <= 0:
		limit = journal.DefaultPageSize
	case limit > journal.MaxPageSize:
		limit = journal.MaxPageSize
	}
	parity, object := uint64(1), q.Object
	if q.Actions[0] == actionHelperAnswered {
		parity = 0
		if len(q.Objects) > 0 {
			object = q.Objects[0]
		}
	}
	var rows []journal.Row
	for id := top; id > 0 && len(rows) < limit; id-- {
		if id%2 != parity {
			continue
		}
		rows = append(rows, journal.Row{
			ID:         id,
			OccurredAt: listEpoch.Add(time.Duration(id) * time.Second),
			Action:     q.Actions[0],
			Object:     object,
			Outcome:    audit.OutcomeSuccess,
			Detail:     q.Detail,
		})
	}
	next := ""
	if len(rows) == limit && rows[len(rows)-1].ID > 2 {
		if r.cursors == nil {
			r.cursors = map[string]pagingCursor{}
		}
		next = "cursor-" + strconv.Itoa(len(r.cursors)+1)
		r.cursors[next] = pagingCursor{selection: selection, last: rows[len(rows)-1].ID}
	}
	return rows, next, nil
}

// recordingReader passes each query to reader and keeps it.
type recordingReader struct {
	reader  journal.Reader
	queries []journal.Query
}

func (r *recordingReader) Query(ctx context.Context, q journal.Query) ([]journal.Row, string, error) {
	r.queries = append(r.queries, q)
	return r.reader.Query(ctx, q)
}

// TestListUsesPaging checks that paging with any Limit reads every use once in the order of one big
// page, signatures with and without an object mixed, that a page as long as what remains is the last,
// and that a zero Limit and a Limit above the reader's maximum give pages of the reader's default and
// maximum size, with every read after a stream's first page passing the cursor the reader handed out
// for that stream.
func TestListUsesPaging(t *testing.T) {
	f := openList(t, "")
	ctx := tenanttest.Enter(t, t.Context(), "tenant-one")
	sandbox := f.sandbox(t, ctx, "sb-1", "sb-2")
	entries := []audit.Entry{
		tokenEntry("sb-1", "h1"),
		signatureEntry("sb-1", "k1"),
		tokenEntry("sb-2", "h2"),
		signatureEntry("sb-2", "k2"),
		objectSignatureEntry("sb-1", "k5"),
		signatureEntry("sb-2", "k3"),
		objectSignatureEntry("sb-2", "k6"),
		tokenEntry("sb-1", "h3"),
		signatureEntry("sb-1", "k4"),
		objectSignatureEntry("sb-2", "k7"),
	}
	f.audit.record(t, ctx, entries...)
	total := len(entries)

	big := f.list(t, ctx, sandbox, exec.UseQuery{Limit: total})
	if len(big.Uses) != total || big.Next != "" {
		t.Fatalf("a page of all %d uses: got %d uses, Next %q", total, len(big.Uses), big.Next)
	}
	for _, limit := range []int{1, 2, 3, 6, 9} {
		var sizes []int
		q := exec.UseQuery{Limit: limit}
		var got []exec.CredentialUse
		for {
			page := f.list(t, ctx, sandbox, q)
			sizes = append(sizes, len(page.Uses))
			got = append(got, page.Uses...)
			if page.Next == "" {
				break
			}
			q.Cursor = page.Next
		}
		checkUses(t, got, big.Uses)
		for i, n := range sizes {
			if want := min(limit, total-i*limit); n != want {
				t.Fatalf("Limit %d: page sizes %v", limit, sizes)
			}
		}
	}

	t.Run("page sizes", func(t *testing.T) {
		reader := &pagingReader{n: 450}
		uses, err := New(Config{DB: f.db, Audit: reader})
		if err != nil {
			t.Fatal(err)
		}
		single := f.sandbox(t, ctx, "sb-paged")
		cases := []struct {
			limit int
			sizes []int
		}{
			{0, slices.Repeat([]int{journal.DefaultPageSize}, 9)},
			{500, []int{journal.MaxPageSize, journal.MaxPageSize, 50}},
		}
		for _, c := range cases {
			reader.limits = nil
			var sizes []int
			seen := map[string]bool{}
			q := exec.UseQuery{Limit: c.limit}
			for {
				page, err := uses.List(ctx, single, q)
				if err != nil {
					t.Fatalf("Limit %d: %v", c.limit, err)
				}
				sizes = append(sizes, len(page.Uses))
				for _, u := range page.Uses {
					seen[u.At.String()] = true
				}
				if page.Next == "" {
					break
				}
				q.Cursor = page.Next
			}
			if !slices.Equal(sizes, c.sizes) || len(seen) != 450 {
				t.Fatalf("Limit %d: page sizes %v with %d distinct uses, want %v with 450", c.limit, sizes, len(seen), c.sizes)
			}
			for _, asked := range reader.limits {
				if asked < 1 || asked > journal.MaxPageSize {
					t.Fatalf("Limit %d: the reader was asked for pages of %v", c.limit, reader.limits)
				}
			}
		}
	})
}

// TestListUsesPagingWithConcurrentWrites checks that rows written between pages neither repeat nor
// hide a row already ordered after the cursor, and that they head a listing started afterwards.
func TestListUsesPagingWithConcurrentWrites(t *testing.T) {
	f := openList(t, "")
	ctx := tenanttest.Enter(t, t.Context(), "tenant-one")
	sandbox := f.sandbox(t, ctx, "sb-1", "sb-2")
	f.audit.record(t, ctx,
		tokenEntry("sb-1", "h1"),
		signatureEntry("sb-2", "k1"),
		tokenEntry("sb-2", "h2"),
		signatureEntry("sb-1", "k2"),
		tokenEntry("sb-1", "h3"),
	)
	before := withoutTimes(t, f.listAll(t, ctx, sandbox, exec.UseQuery{}))

	var got []exec.CredentialUse
	q := exec.UseQuery{Limit: 2}
	for round := 0; ; round++ {
		page := f.list(t, ctx, sandbox, q)
		got = append(got, page.Uses...)
		if page.Next == "" {
			break
		}
		q.Cursor = page.Next
		mark := strconv.Itoa(round)
		f.audit.record(t, ctx, tokenEntry("sb-1", "new-h"+mark), signatureEntry("sb-2", "new-k"+mark))
	}
	checkUses(t, withoutTimes(t, got), before)

	fresh := withoutTimes(t, f.list(t, ctx, sandbox, exec.UseQuery{Limit: 1}).Uses)
	checkUses(t, fresh, []exec.CredentialUse{wantSignature("sb-2", "new-k1")})
}

// TestListUsesBadCursor checks that a cursor List did not hand out is an invalid request, checked
// before the sandbox is looked up, and that so is a cursor whose reader cursors the reader refuses.
func TestListUsesBadCursor(t *testing.T) {
	f := openList(t, "")
	ctx := tenanttest.Enter(t, t.Context(), "tenant-one")
	sandbox := f.sandbox(t, ctx, "sb-1")
	f.audit.record(t, ctx, tokenEntry("sb-1", "h1"), tokenEntry("sb-1", "h2"))
	handed := f.list(t, ctx, sandbox, exec.UseQuery{Limit: 1}).Next
	if handed == "" {
		t.Fatal("no cursor handed out")
	}
	checkUses(t, withoutTimes(t, f.list(t, ctx, sandbox, exec.UseQuery{Cursor: handed}).Uses), []exec.CredentialUse{wantToken("sb-1", "h1")})

	bad := []string{"abc", "-1", "0", "+1", "0" + handed, " " + handed, handed + " ", "1.5", "18446744073709551616", "1,2"}
	// Well-formed positions keying a stream "t" or "s", which List does not hand out.
	bad = append(bad,
		position{Last: 2, After: map[string][]byte{"t0": []byte("3")}}.cursor(),
		position{Last: 2, Done: map[string]bool{"t0": true}}.cursor(),
		position{Last: 2, Done: map[string]bool{"s0": true}}.cursor(),
	)
	for _, sb := range []ids.SandboxID{sandbox, ids.New[ids.SandboxID]()} {
		for _, cursor := range bad {
			_, err := f.uses.List(ctx, sb, exec.UseQuery{Cursor: cursor})
			if !errors.Is(err, exec.ErrInvalidRequest) {
				t.Fatalf("cursor %q: error %v, want one wrapping exec.ErrInvalidRequest", cursor, err)
			}
		}
	}

	handing, refusing := &pagingReader{n: 10}, &pagingReader{n: 10}
	first, err := New(Config{DB: f.db, Audit: handing})
	if err != nil {
		t.Fatal(err)
	}
	second, err := New(Config{DB: f.db, Audit: refusing})
	if err != nil {
		t.Fatal(err)
	}
	page, err := first.List(ctx, sandbox, exec.UseQuery{Limit: 1})
	if err != nil || page.Next == "" {
		t.Fatalf("first page: %+v, %v; want a page with Next", page, err)
	}
	_, err = second.List(ctx, sandbox, exec.UseQuery{Limit: 1, Cursor: page.Next})
	if !errors.Is(err, exec.ErrInvalidRequest) || !errors.Is(err, journal.ErrInvalidQuery) {
		t.Fatalf("a cursor the reader refuses: error %v, want one wrapping exec.ErrInvalidRequest and journal.ErrInvalidQuery", err)
	}
}

// TestListUsesInvalidRequest checks that an invalid query is refused before the sandbox is looked up,
// and that New refuses a configuration without a database handle or an audit reader.
func TestListUsesInvalidRequest(t *testing.T) {
	f := openList(t, "")
	ctx := tenanttest.Enter(t, t.Context(), "tenant-one")
	sandbox := f.sandbox(t, ctx, "sb-1")
	queries := []exec.UseQuery{
		{Limit: -1},
		{Since: listEpoch.Add(time.Second), Until: listEpoch},
	}
	for _, sb := range []ids.SandboxID{sandbox, ids.New[ids.SandboxID]()} {
		for _, q := range queries {
			_, err := f.uses.List(ctx, sb, q)
			if !errors.Is(err, exec.ErrInvalidRequest) {
				t.Fatalf("query %+v: error %v, want one wrapping exec.ErrInvalidRequest", q, err)
			}
		}
	}

	for name, cfg := range map[string]Config{
		"no database handle": {Audit: f.audit.reader},
		"no audit reader":    {DB: f.db},
	} {
		if uses, err := New(cfg); err == nil || uses != nil {
			t.Fatalf("New with %s = %v, %v; want an error", name, uses, err)
		}
	}
}

// TestListUsesNoSuchSandbox checks that a sandbox without a record is exec.ErrNoSuchSandbox.
func TestListUsesNoSuchSandbox(t *testing.T) {
	f := openList(t, "")
	ctx := tenanttest.Enter(t, t.Context(), "tenant-one")
	f.sandbox(t, ctx, "sb-1")
	f.audit.record(t, ctx, tokenEntry("sb-1", "h1"))
	_, err := f.uses.List(ctx, ids.New[ids.SandboxID](), exec.UseQuery{})
	if !errors.Is(err, exec.ErrNoSuchSandbox) {
		t.Fatalf("error %v, want exec.ErrNoSuchSandbox", err)
	}
}

// TestListUsesDestroyedSandbox checks that a destroyed sandbox's uses are listed like any other's.
func TestListUsesDestroyedSandbox(t *testing.T) {
	f := openList(t, "")
	ctx := tenanttest.Enter(t, t.Context(), "tenant-one")
	sandbox := f.sandbox(t, ctx, "sb-1")
	f.audit.record(t, ctx, tokenEntry("sb-1", "h1"), signatureEntry("sb-1", "k1"))
	err := store.TransitionSandbox(ctx, f.db, sandbox, []store.SandboxState{store.SandboxCreating}, store.SandboxDestroyed, listEpoch.Add(time.Hour))
	if err != nil {
		t.Fatalf("destroy the sandbox: %v", err)
	}
	checkUses(t, withoutTimes(t, f.listAll(t, ctx, sandbox, exec.UseQuery{})), []exec.CredentialUse{
		wantSignature("sb-1", "k1"),
		wantToken("sb-1", "h1"),
	})
}

// TestListUsesNoBackend checks that a sandbox the sandbox module has not given an id has an empty
// page, even when the audit holds rows with an empty backend id.
func TestListUsesNoBackend(t *testing.T) {
	f := openList(t, "")
	ctx := tenanttest.Enter(t, t.Context(), "tenant-one")
	sandbox := f.sandbox(t, ctx)
	f.sandbox(t, ctx, "sb-1")
	f.audit.record(t, ctx,
		tokenEntry("", "h-empty"),
		signatureEntry("", "k-empty"),
		tokenEntry("sb-1", "h1"),
		signatureEntry("sb-1", "k1"),
	)
	page := f.list(t, ctx, sandbox, exec.UseQuery{})
	if len(page.Uses) != 0 || page.Next != "" {
		t.Fatalf("page %+v, want an empty last page", page)
	}
}

// TestListUsesHostName checks that a signature's host key fingerprint is given the host name
// known_hosts lists it under as the file reads at the call, that an unlisted fingerprint or a missing
// file gives none, and that an existing file that cannot be read fails the listing with an error whose
// text holds no host path.
func TestListUsesHostName(t *testing.T) {
	path := writeKnownHosts(t, "git.example ssh-ed25519 "+blobField(blobText)+"\n")
	f := openList(t, path)
	ctx := tenanttest.Enter(t, t.Context(), "tenant-one")
	sandbox := f.sandbox(t, ctx, "sb-1")
	f.audit.record(t, ctx,
		signatureRow{backend: "sb-1", outcome: "success", result: "ok", key: "k1", hostKey: blobFingerprint}.entry(),
		signatureRow{backend: "sb-1", outcome: "success", result: "ok", key: "k2", hostKey: "SHA256:unlisted"}.entry(),
		signatureEntry("sb-1", "k3"),
		tokenEntry("sb-1", "h1"),
	)
	want := func(name string) []exec.CredentialUse {
		listed := wantSignature("sb-1", "k1")
		listed.HostKeyFingerprint, listed.HostName = blobFingerprint, name
		unlisted := wantSignature("sb-1", "k2")
		unlisted.HostKeyFingerprint = "SHA256:unlisted"
		return []exec.CredentialUse{wantToken("sb-1", "h1"), wantSignature("sb-1", "k3"), unlisted, listed}
	}
	checkUses(t, withoutTimes(t, f.listAll(t, ctx, sandbox, exec.UseQuery{})), want("git.example"))

	if err := os.WriteFile(path, []byte("mirror.example ssh-ed25519 "+blobField(blobText)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	checkUses(t, withoutTimes(t, f.listAll(t, ctx, sandbox, exec.UseQuery{})), want("mirror.example"))

	for name, knownHosts := range map[string]string{
		"missing file": filepath.Join(t.TempDir(), "known_hosts"),
		"no file":      "",
	} {
		uses, err := New(Config{DB: f.db, Audit: f.audit.reader, KnownHosts: knownHosts})
		if err != nil {
			t.Fatal(err)
		}
		page, err := uses.List(ctx, sandbox, exec.UseQuery{})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		checkUses(t, withoutTimes(t, page.Uses), want(""))
	}

	dir := t.TempDir()
	unreadable, err := New(Config{DB: f.db, Audit: f.audit.reader, KnownHosts: dir})
	if err != nil {
		t.Fatal(err)
	}
	_, err = unreadable.List(ctx, sandbox, exec.UseQuery{})
	if err == nil || strings.Contains(err.Error(), dir) || !errors.Is(err, syscall.EISDIR) {
		t.Fatalf("listing with a directory as known_hosts: error %v, want one wrapping EISDIR whose text holds no path", err)
	}
	if _, err := unreadable.List(ctx, sandbox, exec.UseQuery{Limit: 2}); err != nil {
		t.Fatalf("a page without a host key fingerprint reads no known_hosts, got %v", err)
	}
}

// TestListUsesReadFailure checks that a failed audit read fails the listing with journal.ErrReadFailed
// still matchable and neither the driver's nor speed's text in the error's.
func TestListUsesReadFailure(t *testing.T) {
	f := openList(t, "")
	ctx := tenanttest.Enter(t, t.Context(), "tenant-one")
	sandbox := f.sandbox(t, ctx, "sb-1")
	uses, err := New(Config{DB: f.db, Audit: failingReader{}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = uses.List(ctx, sandbox, exec.UseQuery{})
	if !errors.Is(err, journal.ErrReadFailed) {
		t.Fatalf("a failed audit read: error %v, want one wrapping journal.ErrReadFailed", err)
	}
	if text := err.Error(); strings.Contains(text, driverText) || strings.Contains(text, journal.ErrReadFailed.Error()) {
		t.Fatalf("a failed audit read: error text %q holds the reader's text", text)
	}
}

// TestListUsesTenants checks that each tenant lists only its own sandbox's rows, even under the same
// backend id, that another tenant's sandbox id is exec.ErrNoSuchSandbox, and that a context without
// a tenant is refused.
func TestListUsesTenants(t *testing.T) {
	f := openList(t, "")
	contexts := map[string]context.Context{
		"one": tenanttest.Enter(t, t.Context(), "tenant-one"),
		"two": tenanttest.Enter(t, t.Context(), "tenant-two"),
	}
	sandboxes := map[string]ids.SandboxID{}
	for name, ctx := range contexts {
		sandboxes[name] = f.sandbox(t, ctx, "sb-1")
		f.audit.record(t, ctx, tokenEntry("sb-1", "h-"+name), signatureEntry("sb-1", "k-"+name))
	}
	for name, ctx := range contexts {
		checkUses(t, withoutTimes(t, f.listAll(t, ctx, sandboxes[name], exec.UseQuery{})), []exec.CredentialUse{
			wantSignature("sb-1", "k-"+name),
			wantToken("sb-1", "h-"+name),
		})
	}
	if _, err := f.uses.List(contexts["one"], sandboxes["two"], exec.UseQuery{}); !errors.Is(err, exec.ErrNoSuchSandbox) {
		t.Fatalf("tenant one reading tenant two's sandbox: error %v, want exec.ErrNoSuchSandbox", err)
	}
	if _, err := f.uses.List(t.Context(), sandboxes["one"], exec.UseQuery{}); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Fatalf("a context without a tenant: error %v, want tenant.ErrNoTenantInContext", err)
	}
}

// TestListUsesValuesAbsent checks that a detail the mapping does not read appears nowhere in a
// listing.
func TestListUsesValuesAbsent(t *testing.T) {
	const planted = "s3cr3t-Vq7xPz2LkM9wR4tY"
	f := openList(t, "")
	ctx := tenanttest.Enter(t, t.Context(), "tenant-one")
	sandbox := f.sandbox(t, ctx, "sb-1")
	token := tokenEntry("sb-1", "h1")
	token.Detail["value"] = planted
	signature := signatureEntry("sb-1", "k1")
	signature.Detail["value"] = planted
	f.audit.record(t, ctx, token, signature)

	page := f.list(t, ctx, sandbox, exec.UseQuery{})
	checkUses(t, withoutTimes(t, page.Uses), []exec.CredentialUse{wantSignature("sb-1", "k1"), wantToken("sb-1", "h1")})
	if strings.Contains(fmt.Sprintf("%+v", page), planted) {
		t.Fatal("the listing holds the detail the mapping does not read")
	}
}
