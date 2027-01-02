package handlers_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/credentials"
	"github.com/wangzw/deepflow/internal/flow/internal/handlers"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
)

const project ids.ProjectID = "0190a0b2-0000-7000-8000-000000000d01"

var _ core.Handler = (*handlers.CheckHandler)(nil)

// TestCheckHandler checks that the handler asks exec for the names of the
// action and gives the missing ones back as data, and that an error of exec
// becomes a failure whose detail is its class, with nothing of its text.
func TestCheckHandler(t *testing.T) {
	ctx := tenanttest.Enter(t, context.Background(), "tenant-a")
	a := credentials.CheckAction(project, "p1", []string{"SSH_KEY", "NPM"})
	var asked []string
	exec := &porttest.Exec{CheckCredentialsFunc: func(_ context.Context, names []string) ([]port.MissingCredential, error) {
		asked = slices.Clone(names)
		return []port.MissingCredential{{Name: "NPM", Reason: port.MissingReasonAbsent}}, nil
	}}
	h := handlers.NewCheckHandler(exec)
	if h.Kind() != core.ActionCheckCredentials {
		t.Errorf("kind %s", h.Kind())
	}
	if ok, err := h.Recheck(nil, a); !ok || err != nil {
		t.Errorf("Recheck = %v, %v", ok, err)
	}
	out, err := h.Execute(ctx, a, core.Execution{Key: "k"})
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != core.StatusDone || !slices.Equal(asked, []string{"SSH_KEY", "NPM"}) {
		t.Fatalf("outcome %+v, asked %v", out, asked)
	}
	missing, err := credentials.DecodeCheckResult(out)
	if err != nil || !slices.Equal(missing, []string{"NPM"}) {
		t.Errorf("missing %v, %v", missing, err)
	}

	all := &porttest.Exec{CheckCredentialsFunc: func(context.Context, []string) ([]port.MissingCredential, error) { return nil, nil }}
	out, err = handlers.NewCheckHandler(all).Execute(ctx, a, core.Execution{Key: "k"})
	if m, derr := credentials.DecodeCheckResult(out); err != nil || derr != nil || out.Status != core.StatusDone || len(m) != 0 {
		t.Errorf("nothing missing: %+v, %v, %v", out, err, derr)
	}

	refused := errors.New("open /home/user/.credentials/SSH_KEY: permission denied")
	failing := &porttest.Exec{CheckCredentialsFunc: func(context.Context, []string) ([]port.MissingCredential, error) {
		return nil, refused
	}}
	out, err = handlers.NewCheckHandler(failing).Execute(ctx, a, core.Execution{Key: "k"})
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != core.StatusFailed || out.Uncounted || len(out.Data) != 0 {
		t.Fatalf("outcome %+v", out)
	}
	if want := "reading the credential directory: " + errclass.Of(refused); out.Detail != want {
		t.Errorf("detail %q, want %q", out.Detail, want)
	}
	for _, leak := range []string{"/home", "permission", "SSH_KEY"} {
		if strings.Contains(out.Detail, leak) {
			t.Errorf("detail %q carries %q of the error", out.Detail, leak)
		}
	}

	bad := a
	bad.Payload = nil
	if _, err := h.Execute(ctx, bad, core.Execution{Key: "k"}); err == nil {
		t.Error("an action without names executed")
	}
}
