package reconcile

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
)

type sandboxDouble struct {
	SandboxSource
	listed []SandboxFact
	err    error
}

func (d sandboxDouble) List(context.Context) ([]SandboxFact, error) { return d.listed, d.err }

func TestCollectSandboxesListed(t *testing.T) {
	d := sandboxDouble{listed: []SandboxFact{
		{ID: ids.SandboxID("sb-c"), Label: "c", State: SandboxRecordDestroyed},
		{ID: ids.SandboxID("sb-a"), Label: "a"},
		{ID: ids.SandboxID("sb-b"), Label: "b"},
	}}
	got, err := collectSandboxes(context.Background(), d)
	if err != nil {
		t.Fatalf("collectSandboxes: %v", err)
	}
	want := SandboxFacts{BackendReachable: true, Sandboxes: []SandboxFact{
		{ID: "sb-a", Label: "a"},
		{ID: "sb-b", Label: "b"},
		{ID: "sb-c", Label: "c", State: SandboxRecordDestroyed},
	}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	if d.listed[0].ID != "sb-c" {
		t.Fatalf("the source's slice was reordered: %+v", d.listed)
	}

	empty, err := collectSandboxes(context.Background(), sandboxDouble{})
	if err != nil || !empty.BackendReachable || len(empty.Sandboxes) != 0 {
		t.Fatalf("empty list: %+v, %v", empty, err)
	}
}

func TestCollectSandboxesUnreachable(t *testing.T) {
	for name, err := range map[string]error{
		"bare":    ErrSandboxBackendUnreachable,
		"wrapped": fmt.Errorf("dial: %w", ErrSandboxBackendUnreachable),
	} {
		t.Run(name, func(t *testing.T) {
			d := sandboxDouble{listed: []SandboxFact{{ID: "sb-a"}}, err: err}
			got, gotErr := collectSandboxes(context.Background(), d)
			if gotErr != nil {
				t.Fatalf("unreachable backend must not be an error: %v", gotErr)
			}
			if got.BackendReachable || len(got.Sandboxes) != 0 {
				t.Fatalf("got %+v, want unreachable and no sandboxes", got)
			}
		})
	}
}

func TestCollectSandboxesError(t *testing.T) {
	boom := errors.New("boom")
	got, err := collectSandboxes(context.Background(), sandboxDouble{listed: []SandboxFact{{ID: "sb-a"}}, err: boom})
	if !errors.Is(err, boom) {
		t.Fatalf("error %v does not reach the source error", err)
	}
	if !strings.Contains(err.Error(), "sandboxes") {
		t.Fatalf("error %q does not name the step", err)
	}
	if !reflect.DeepEqual(got, SandboxFacts{}) {
		t.Fatalf("got %+v, want zero facts", got)
	}
}
