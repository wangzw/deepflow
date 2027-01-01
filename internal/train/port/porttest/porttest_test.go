package porttest

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/port"
)

func TestPortsSatisfiedByFakes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("exec", func(t *testing.T) {
		t.Parallel()
		var e Exec
		var _ port.Exec = &e

		if _, err := e.CheckCredentials(ctx, []string{"a"}); !errors.Is(err, ErrNotScripted) || !strings.Contains(err.Error(), "CheckCredentials") {
			t.Fatalf("unscripted CheckCredentials err = %v", err)
		}
		e.CheckCredentialsFunc = func(_ context.Context, names []string) ([]string, error) {
			return names[1:], nil
		}
		missing, err := e.CheckCredentials(ctx, []string{"a", "b"})
		if err != nil || !reflect.DeepEqual(missing, []string{"b"}) {
			t.Fatalf("scripted CheckCredentials = %v, %v", missing, err)
		}
		req := port.StepRequest{Source: "fetch", Args: []string{"x"}}
		if _, err := e.StartStep(ctx, req); !errors.Is(err, ErrNotScripted) {
			t.Fatalf("unscripted StartStep err = %v", err)
		}
		want := []Call{
			{Method: "CheckCredentials", Args: []any{[]string{"a"}}},
			{Method: "CheckCredentials", Args: []any{[]string{"a", "b"}}},
			{Method: "StartStep", Args: []any{req}},
		}
		if got := e.Calls(); !reflect.DeepEqual(got, want) {
			t.Fatalf("calls = %v, want %v", got, want)
		}
	})

	t.Run("external", func(t *testing.T) {
		t.Parallel()
		var x External
		var _ port.External = &x

		if _, err := x.BranchTip(ctx, "p", "main"); !errors.Is(err, ErrNotScripted) || !strings.Contains(err.Error(), "BranchTip") {
			t.Fatalf("unscripted BranchTip err = %v", err)
		}
		x.ContainsCommitFunc = func(_ context.Context, _ ids.ProjectID, branch string, c train.Commit) (bool, error) {
			return branch == "main" && c == "abc", nil
		}
		ok, err := x.ContainsCommit(ctx, "p", "main", "abc")
		if err != nil || !ok {
			t.Fatalf("scripted ContainsCommit = %v, %v", ok, err)
		}
		if err := x.DeleteBranch(ctx, "p", "b", "k"); !errors.Is(err, ErrNotScripted) {
			t.Fatalf("unscripted DeleteBranch err = %v", err)
		}
		if err := x.RetryTipCheck(ctx, "p", "main", "abc", "k1"); !errors.Is(err, ErrNotScripted) || !strings.Contains(err.Error(), "RetryTipCheck") {
			t.Fatalf("unscripted RetryTipCheck err = %v", err)
		}
		x.RetryTipCheckFunc = func(_ context.Context, _ ids.ProjectID, _ string, _ train.Commit, key ids.IdempotencyKey) error {
			if key == "k2" {
				return port.ErrNotApplied
			}
			return nil
		}
		if err := x.RetryTipCheck(ctx, "p", "main", "abc", "k2"); !errors.Is(err, port.ErrNotApplied) {
			t.Fatalf("scripted RetryTipCheck err = %v", err)
		}
		if _, err := x.BranchLink(ctx, nil, "p", "train/1"); !errors.Is(err, ErrNotScripted) || !strings.Contains(err.Error(), "BranchLink") {
			t.Fatalf("unscripted BranchLink err = %v", err)
		}
		x.BranchLinkFunc = func(_ context.Context, _ *gorm.DB, _ ids.ProjectID, branch string) (string, error) {
			return "https://git.example/tree/" + branch, nil
		}
		if link, err := x.BranchLink(ctx, nil, "p", "train/2"); err != nil || link != "https://git.example/tree/train/2" {
			t.Fatalf("scripted BranchLink = %q, %v", link, err)
		}
		want := []Call{
			{Method: "BranchTip", Args: []any{ids.ProjectID("p"), "main"}},
			{Method: "ContainsCommit", Args: []any{ids.ProjectID("p"), "main", train.Commit("abc")}},
			{Method: "DeleteBranch", Args: []any{ids.ProjectID("p"), "b", ids.IdempotencyKey("k")}},
			{Method: "RetryTipCheck", Args: []any{ids.ProjectID("p"), "main", train.Commit("abc"), ids.IdempotencyKey("k1")}},
			{Method: "RetryTipCheck", Args: []any{ids.ProjectID("p"), "main", train.Commit("abc"), ids.IdempotencyKey("k2")}},
			{Method: "BranchLink", Args: []any{ids.ProjectID("p"), "train/1"}},
			{Method: "BranchLink", Args: []any{ids.ProjectID("p"), "train/2"}},
		}
		if got := x.Calls(); !reflect.DeepEqual(got, want) {
			t.Fatalf("calls = %v, want %v", got, want)
		}
	})

	t.Run("concurrent", func(t *testing.T) {
		t.Parallel()
		var e Exec
		var wg sync.WaitGroup
		for range 20 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = e.ResumeProjectSandbox(ctx, "p")
			}()
		}
		wg.Wait()
		if n := len(e.Calls()); n != 20 {
			t.Fatalf("recorded %d calls, want 20", n)
		}
	})
}
