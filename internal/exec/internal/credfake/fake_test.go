package credfake

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
)

func enter(t *testing.T, id tenant.ID) context.Context {
	t.Helper()
	return tenanttest.Enter(t, context.Background(), id)
}

func static(name, value string) credential.Spec {
	return credential.Spec{Name: name, Kind: "static", Fields: map[string][]byte{"value": []byte(value)}}
}

func mustCreate(t *testing.T, ctx context.Context, f *Fake, s credential.Spec) credential.Credential {
	t.Helper()
	c, err := f.Credentials().Create(ctx, s)
	if err != nil {
		t.Fatalf("Create %s: %v", s.Name, err)
	}
	return c
}

func wantErr(t *testing.T, what string, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("%s: got %v, want %v", what, err, target)
	}
}

func mustGet(t *testing.T, ctx context.Context, f *Fake, id string) credential.Credential {
	t.Helper()
	c, err := f.Credentials().Get(ctx, id)
	if err != nil {
		t.Fatalf("Get %s: %v", id, err)
	}
	return c
}

func storedFields(t *testing.T, f *Fake, id string) map[string][]byte {
	t.Helper()
	for _, s := range f.Stored() {
		if s.Credential.ID == id {
			return s.Fields
		}
	}
	t.Fatalf("credential %s is not stored", id)
	return nil
}

// TestFakeCredentials checks the fake's credential.Credentials against speed's
// rules for the methods exec uses, and the fake's controls and inspection.
func TestFakeCredentials(t *testing.T) {
	t.Run("create", func(t *testing.T) {
		f, ctx := New(), enter(t, "t1")
		a := mustCreate(t, ctx, f, static("named:A", "v"))
		if a.Version != 1 || a.Form != credential.FormValue || a.State != credential.StateValid || a.Unavailable != "" {
			t.Fatalf("created %+v", a)
		}
		_, err := f.Credentials().Create(ctx, static("named:A", "w"))
		wantErr(t, "same name and owner", err, credential.ErrNameTaken)
		user := static("named:A", "w")
		user.Owner.User = "u1"
		b := mustCreate(t, ctx, f, user)
		c := mustCreate(t, enter(t, "t2"), f, static("named:A", "w"))
		if a.ID == b.ID || a.ID == c.ID || b.ID == c.ID {
			t.Fatalf("IDs %s, %s, %s are not distinct", a.ID, b.ID, c.ID)
		}
		agent := credential.Spec{Name: "ssh-agent:host", Kind: "ssh-agent", Fields: map[string][]byte{"agent": []byte("host")}}
		if s := mustCreate(t, ctx, f, agent); s.Form != credential.FormSigning {
			t.Fatalf("ssh-agent form %q", s.Form)
		}
		for name, s := range map[string]credential.Spec{
			"static without fields":   {Name: "x", Kind: "static"},
			"ssh-agent without agent": {Name: "x", Kind: "ssh-agent", Fields: map[string][]byte{"fingerprints": nil}},
			"ssh-agent extra field":   {Name: "x", Kind: "ssh-agent", Fields: map[string][]byte{"agent": []byte("h"), "k": nil}},
			"ssh-agent of a user":     {Name: "x", Kind: "ssh-agent", Owner: credential.Owner{User: "u1"}, Fields: agent.Fields},
			"empty name":              static("", "v"),
			"long name":               static(strings.Repeat("n", maxNameLength+1), "v"),
		} {
			_, err = f.Credentials().Create(ctx, s)
			wantErr(t, name, err, credential.ErrInvalidSpec)
		}
		_, err = f.Credentials().Create(ctx, credential.Spec{Name: "x", Kind: "oauth", Fields: agent.Fields})
		wantErr(t, "unknown kind", err, credential.ErrUnknownKind)
		given := static("x", "v")
		given.ID = "mine"
		_, err = f.Credentials().Create(ctx, given)
		wantErr(t, "given ID", err, credential.ErrUnsupported)
	})

	t.Run("replace keeps availability", func(t *testing.T) {
		f, ctx := New(), enter(t, "t1")
		a := mustCreate(t, ctx, f, static("named:A", "old"))
		b := mustCreate(t, ctx, f, static("named:B", "old"))
		if err := f.Credentials().Disable(ctx, a.ID); err != nil {
			t.Fatal(err)
		}
		if err := f.SetUnavailable("t1", b.ID, credential.UnavailableKindMissing); err != nil {
			t.Fatal(err)
		}
		for id, want := range map[string]credential.Unavailable{a.ID: credential.UnavailableDisabled, b.ID: credential.UnavailableKindMissing} {
			got, err := f.Credentials().Replace(ctx, id, map[string][]byte{"value": []byte("new")})
			if err != nil {
				t.Fatal(err)
			}
			if got.Version != 2 || got.Unavailable != want {
				t.Fatalf("replaced %s: version %d, unavailable %q", id, got.Version, got.Unavailable)
			}
			if !bytes.Equal(storedFields(t, f, id)["value"], []byte("new")) {
				t.Fatalf("the fields of %s were not replaced", id)
			}
		}
		_, err := f.Credentials().Replace(ctx, a.ID, nil)
		wantErr(t, "no fields", err, credential.ErrInvalidSpec)
		_, err = f.Credentials().Replace(ctx, "none", map[string][]byte{"value": nil})
		wantErr(t, "unknown", err, credential.ErrNotFound)
	})

	t.Run("disable and enable", func(t *testing.T) {
		f, ctx := New(), enter(t, "t1")
		a := mustCreate(t, ctx, f, static("named:A", "v"))
		steps := []struct {
			do   func(context.Context, string) error
			want credential.Unavailable
		}{
			{f.Credentials().Disable, credential.UnavailableDisabled},
			{f.Credentials().Disable, credential.UnavailableDisabled},
			{f.Credentials().Enable, ""},
			{f.Credentials().Enable, ""},
		}
		for i, s := range steps {
			if err := s.do(ctx, a.ID); err != nil {
				t.Fatal(err)
			}
			if got := mustGet(t, ctx, f, a.ID).Unavailable; got != s.want {
				t.Fatalf("step %d: unavailable %q, want %q", i, got, s.want)
			}
		}
		wantErr(t, "disable unknown", f.Credentials().Disable(ctx, "none"), credential.ErrNotFound)
		wantErr(t, "enable unknown", f.Credentials().Enable(ctx, "none"), credential.ErrNotFound)
		wantErr(t, "set unknown", f.SetUnavailable("t1", "none", credential.UnavailableKindMissing), credential.ErrNotFound)
	})

	t.Run("get and list", func(t *testing.T) {
		f, ctx := New(), enter(t, "t1")
		mustCreate(t, ctx, f, static("named:B", "v"))
		mustCreate(t, ctx, f, static("named:A", "v"))
		user := static("named:A", "v")
		user.Owner.User = "u1"
		mustCreate(t, ctx, f, user)
		mustCreate(t, ctx, f, credential.Spec{Name: "ssh-agent:h", Kind: "ssh-agent", Fields: map[string][]byte{"agent": []byte("h")}})
		mustCreate(t, enter(t, "t2"), f, static("named:C", "v"))
		names := func(q credential.ListQuery) string {
			list, err := f.Credentials().List(ctx, q)
			if err != nil {
				t.Fatal(err)
			}
			var out []string
			for _, c := range list {
				out = append(out, c.Owner.User+"/"+c.Name)
			}
			return strings.Join(out, " ")
		}
		for _, tc := range []struct {
			q    credential.ListQuery
			want string
		}{
			{credential.ListQuery{}, "/named:A /named:B /ssh-agent:h u1/named:A"},
			{credential.ListQuery{Owner: &credential.Owner{}, Kind: "static"}, "/named:A /named:B"},
			{credential.ListQuery{Kind: "ssh-agent"}, "/ssh-agent:h"},
			{credential.ListQuery{Owner: &credential.Owner{User: "u1"}}, "u1/named:A"},
		} {
			if got := names(tc.q); got != tc.want {
				t.Fatalf("List %+v: %q, want %q", tc.q, got, tc.want)
			}
		}
		_, err := f.Credentials().Get(ctx, "none")
		wantErr(t, "get unknown", err, credential.ErrNotFound)
	})

	t.Run("delete refused while held unless forced", func(t *testing.T) {
		f, ctx := New(), enter(t, "t1")
		a := mustCreate(t, ctx, f, static("named:A", "v"))
		b := mustCreate(t, ctx, f, static("named:B", "v"))
		h := credential.Holder{Kind: "exec", ID: "named:A"}
		if err := f.Uses().Hold(ctx, h, credential.HoldOptions{}, map[string]credential.Use{"A": {Credential: a.ID}}); err != nil {
			t.Fatal(err)
		}
		wantErr(t, "held", f.Credentials().Delete(ctx, a.ID, credential.DeleteOptions{}), credential.ErrInUse)
		for id, o := range map[string]credential.DeleteOptions{a.ID: {Force: true}, b.ID: {}} {
			if err := f.Credentials().Delete(ctx, id, o); err != nil {
				t.Fatal(err)
			}
			_, err := f.Credentials().Get(ctx, id)
			wantErr(t, "get deleted", err, credential.ErrNotFound)
		}
		mustCreate(t, ctx, f, static("named:A", "v"))
		wantErr(t, "delete unknown", f.Credentials().Delete(ctx, a.ID, credential.DeleteOptions{}), credential.ErrNotFound)
	})

	t.Run("no tenant and unsupported methods", func(t *testing.T) {
		f, ctx := New(), context.Background()
		_, err := f.Credentials().Create(ctx, static("named:A", "v"))
		wantErr(t, "create", err, credential.ErrNotFound)
		_, err = f.Credentials().List(ctx, credential.ListQuery{})
		wantErr(t, "list", err, credential.ErrNotFound)
		ctx = enter(t, "t1")
		_, err = f.Credentials().Update(ctx, "x", credential.Patch{})
		wantUnsupported(t, err)
		_, err = f.Credentials().Holders(ctx, "x")
		wantUnsupported(t, err)
		_, err = f.Credentials().Kinds(ctx)
		wantUnsupported(t, err)
	})

	t.Run("controls and call log", func(t *testing.T) {
		f, ctx := New(), enter(t, "t1")
		first, second := errors.New("first"), errors.New("second")
		f.FailNext(MethodCreate, first)
		f.FailNext(MethodCreate, second)
		for _, want := range []error{first, second} {
			_, err := f.Credentials().Create(ctx, static("named:A", "v"))
			wantErr(t, "injected", err, want)
		}
		a := mustCreate(t, ctx, f, static("named:A", "v"))

		release := make(chan struct{})
		entered := f.BlockNext(MethodReplace, release)
		done := make(chan error)
		go func() {
			_, err := f.Credentials().Replace(ctx, a.ID, map[string][]byte{"value": []byte("w")})
			done <- err
		}()
		<-entered
		if v := mustGet(t, ctx, f, a.ID).Version; v != 1 {
			t.Fatalf("a blocked Replace changed the version to %d", v)
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}

		cancelled, cancel := context.WithCancel(ctx)
		entered = f.BlockNext(MethodDisable, make(chan struct{}))
		go func() { done <- f.Credentials().Disable(cancelled, a.ID) }()
		<-entered
		cancel()
		wantErr(t, "cancelled while blocked", <-done, context.Canceled)
		if got := mustGet(t, ctx, f, a.ID); got.Version != 2 || got.Unavailable != "" {
			t.Fatalf("after the blocked calls: %+v", got)
		}

		var log []string
		for _, c := range f.Calls() {
			log = append(log, string(c.Method)+":"+string(c.Tenant)+":"+c.ID+c.Name)
		}
		want := "Create:t1:named:A Create:t1:named:A Create:t1:named:A Replace:t1:" + a.ID + " Get:t1:" + a.ID +
			" Disable:t1:" + a.ID + " Get:t1:" + a.ID
		if got := strings.Join(log, " "); got != want {
			t.Fatalf("calls %q, want %q", got, want)
		}
	})
}

func wantUnsupported(t *testing.T, err error) {
	t.Helper()
	wantErr(t, "unsupported", err, credential.ErrUnsupported)
	if !strings.Contains(err.Error(), "credfake") {
		t.Fatalf("%v does not name the fake", err)
	}
}

// TestFakeUses checks the fake's credential.Uses: Hold replacing a holder's
// uses, Value following the credential, Release, and deleted credentials.
func TestFakeUses(t *testing.T) {
	h := credential.Holder{Kind: "exec", ID: "named:A"}
	setup := func(t *testing.T) (*Fake, context.Context, credential.Credential, credential.Credential) {
		f, ctx := New(), enter(t, "t1")
		return f, ctx, mustCreate(t, ctx, f, static("named:A", "v1")), mustCreate(t, ctx, f, static("named:B", "v1"))
	}
	hold := func(ctx context.Context, f *Fake, set map[string]credential.Use) error {
		return f.Uses().Hold(ctx, h, credential.HoldOptions{}, set)
	}
	aliases := func(f *Fake) string {
		var out []string
		for _, held := range f.Holdings() {
			out = append(out, held.Holder.ID+"{")
			for alias, u := range held.Uses {
				out = append(out, alias+"="+u.Credential)
			}
			out = append(out, "}")
		}
		return strings.Join(out, "")
	}

	t.Run("hold replaces the set", func(t *testing.T) {
		f, ctx, a, b := setup(t)
		if err := hold(ctx, f, map[string]credential.Use{"A": {Credential: a.ID}, "B": {Credential: b.ID}}); err != nil {
			t.Fatal(err)
		}
		if err := hold(ctx, f, map[string]credential.Use{"A": {Credential: a.ID}}); err != nil {
			t.Fatal(err)
		}
		if got := aliases(f); got != "named:A{A="+a.ID+"}" {
			t.Fatalf("holdings %q", got)
		}
		for name, set := range map[string]map[string]credential.Use{
			"unknown credential":   {"A": {Credential: "none"}},
			"params":               {"A": {Credential: a.ID, Params: map[string]string{"k": "v"}}},
			"renew-before outside": {"A": {Credential: a.ID, RenewBefore: 1.5}},
		} {
			wantErr(t, name, hold(ctx, f, set), credential.ErrInvalidUse)
		}
		other := mustCreate(t, enter(t, "t2"), f, static("named:A", "v"))
		wantErr(t, "another tenant's credential", hold(ctx, f, map[string]credential.Use{"A": {Credential: other.ID}}),
			credential.ErrInvalidUse)
		if err := hold(ctx, f, nil); err != nil {
			t.Fatal(err)
		}
		if got := aliases(f); got != "named:A{}" {
			t.Fatalf("holdings after an empty set %q", got)
		}
	})

	t.Run("value follows the credential", func(t *testing.T) {
		f, ctx, a, _ := setup(t)
		agent := mustCreate(t, ctx, f, credential.Spec{Name: "ssh-agent:h", Kind: "ssh-agent", Fields: map[string][]byte{"agent": []byte("h")}})
		if err := f.Credentials().Disable(ctx, a.ID); err != nil {
			t.Fatal(err)
		}
		if err := hold(ctx, f, map[string]credential.Use{"A": {Credential: a.ID}, "S": {Credential: agent.ID}}); err != nil {
			t.Fatalf("holding a disabled credential: %v", err)
		}
		_, err := f.Uses().Value(ctx, h, "A")
		wantErr(t, "disabled", err, credential.ErrUnavailable)
		if err = f.Credentials().Enable(ctx, a.ID); err != nil {
			t.Fatal(err)
		}
		if _, err = f.Credentials().Replace(ctx, a.ID, map[string][]byte{"value": []byte("v2")}); err != nil {
			t.Fatal(err)
		}
		v, err := f.Uses().Value(ctx, h, "A")
		if err != nil {
			t.Fatal(err)
		}
		if v.Version != 2 || !bytes.Equal(v.Fields["value"], []byte("v2")) {
			t.Fatalf("Value gave version %d and fields other than the replaced ones", v.Version)
		}
		if err = f.SetUnavailable("t1", a.ID, credential.UnavailableKindMissing); err != nil {
			t.Fatal(err)
		}
		_, err = f.Uses().Value(ctx, h, "A")
		wantErr(t, "kind missing", err, credential.ErrUnavailable)
		_, err = f.Uses().Value(ctx, h, "S")
		wantErr(t, "signing alias", err, credential.ErrInvalidUse)
		_, err = f.Uses().Value(ctx, h, "none")
		wantErr(t, "unknown alias", err, credential.ErrNotFound)
		_, err = f.Uses().Value(ctx, credential.Holder{Kind: "exec", ID: "none"}, "A")
		wantErr(t, "unknown holder", err, credential.ErrNotFound)
	})

	t.Run("deleted credential", func(t *testing.T) {
		f, ctx, a, _ := setup(t)
		if err := hold(ctx, f, map[string]credential.Use{"A": {Credential: a.ID}}); err != nil {
			t.Fatal(err)
		}
		if err := f.Credentials().Delete(ctx, a.ID, credential.DeleteOptions{Force: true}); err != nil {
			t.Fatal(err)
		}
		_, err := f.Uses().Value(ctx, h, "A")
		wantErr(t, "deleted", err, credential.ErrUnavailable)
		if err = hold(ctx, f, map[string]credential.Use{"A": {Credential: a.ID}}); err != nil {
			t.Fatalf("keeping the alias of a deleted credential: %v", err)
		}
		wantErr(t, "new alias", hold(ctx, f, map[string]credential.Use{"B": {Credential: a.ID}}), credential.ErrInvalidUse)
	})

	t.Run("release", func(t *testing.T) {
		f, ctx, a, _ := setup(t)
		if err := hold(ctx, f, map[string]credential.Use{"A": {Credential: a.ID}}); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := f.Uses().Release(ctx, h); err != nil {
				t.Fatal(err)
			}
		}
		if got := aliases(f); got != "" {
			t.Fatalf("holdings after Release %q", got)
		}
		_, err := f.Uses().Value(ctx, h, "A")
		wantErr(t, "released", err, credential.ErrNotFound)
		if err = f.Credentials().Delete(ctx, a.ID, credential.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("no tenant and unsupported methods", func(t *testing.T) {
		f, ctx := New(), context.Background()
		wantErr(t, "hold", hold(ctx, f, nil), credential.ErrNotFound)
		_, err := f.Uses().Value(ctx, h, "A")
		wantErr(t, "value", err, credential.ErrNotFound)
		wantErr(t, "release", f.Uses().Release(ctx, h), credential.ErrNotFound)
		ctx = enter(t, "t1")
		u := f.Uses()
		_, err = u.Preview(ctx, credential.HoldOptions{}, nil)
		wantUnsupported(t, err)
		wantUnsupported(t, u.Refresh(ctx, h))
		_, err = u.Snapshot(ctx, h)
		wantUnsupported(t, err)
		_, err = u.Directory(ctx, h, "A")
		wantUnsupported(t, err)
		_, _, err = u.Sequences(ctx, "exec", "", 1)
		wantUnsupported(t, err)
		_, err = u.Keys(ctx, h, "A")
		wantUnsupported(t, err)
		_, err = u.Sign(ctx, h, "A", credential.SignRequest{})
		wantUnsupported(t, err)
	})

	t.Run("concurrent use", func(t *testing.T) {
		f, ctx, a, _ := setup(t)
		var wg sync.WaitGroup
		for i := range 8 {
			wg.Go(func() {
				holder := credential.Holder{Kind: "exec", ID: string(rune('a' + i))}
				if err := f.Uses().Hold(ctx, holder, credential.HoldOptions{}, map[string]credential.Use{"A": {Credential: a.ID}}); err != nil {
					t.Error(err)
				}
				if _, err := f.Credentials().Replace(ctx, a.ID, map[string][]byte{"value": []byte("v")}); err != nil {
					t.Error(err)
				}
				if _, err := f.Uses().Value(ctx, holder, "A"); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		if v := mustGet(t, ctx, f, a.ID).Version; v != 9 {
			t.Fatalf("version %d after eight replacements", v)
		}
	})
}
