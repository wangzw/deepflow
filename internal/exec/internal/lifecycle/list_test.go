package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/sandbox"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/sandboxfake"
)

// pagedSandboxes answers List in pages of at most limit sandboxes when the query sets no limit.
type pagedSandboxes struct {
	sandbox.Sandboxes
	limit int
}

func (p *pagedSandboxes) List(ctx context.Context, q sandbox.ListQuery) ([]sandbox.Sandbox, error) {
	if q.Limit == 0 {
		q.Limit = p.limit
	}
	return p.Sandboxes.List(ctx, q)
}

func listedText(l exec.ListedSandbox) string {
	tm := func(t *time.Time) string {
		if t == nil {
			return "-"
		}
		return t.UTC().Format(time.RFC3339)
	}
	return fmt.Sprintf("%s id=%s backend=%s project=%s kind=%s labels=%v state=%s created=%s running=%s suspended=%s destroyed=%s",
		l.Record, l.ID, l.BackendID, l.Project, l.Kind, l.Labels, l.State,
		tm(&l.CreatedAt), tm(l.RunningSince), tm(l.SuspendedAt), tm(l.DestroyedAt))
}

func wantListed(t *testing.T, got, want []exec.ListedSandbox) {
	t.Helper()
	var g, w []string
	for _, l := range got {
		g = append(g, listedText(l))
	}
	for _, l := range want {
		w = append(w, listedText(l))
	}
	if strings.Join(g, "\n") != strings.Join(w, "\n") {
		t.Fatalf("listed:\n  got\n    %s\n  want\n    %s", strings.Join(g, "\n    "), strings.Join(w, "\n    "))
	}
}

func backendIDs(ls []exec.ListedSandbox) []string {
	out := []string{}
	for _, l := range ls {
		out = append(out, l.BackendID)
	}
	return out
}

func ptr(t time.Time) *time.Time { return &t }

// TestListClassification checks the record status, labels, state and times List gives each backend
// sandbox, the translation of the query, paging, and an unreachable backend.
func TestListClassification(t *testing.T) {
	h := newHarness(t)
	ctx := h.ctx()
	created := func(key, session string) SandboxRecord {
		t.Helper()
		r := h.request(key)
		r.Labels = map[string]string{"session": session}
		rec := h.create(ctx, r)
		h.clock.Advance(time.Minute)
		return rec
	}
	a := created("key-a", "s1")
	b := created("key-b", "s2")
	lostB := h.clock.Now()
	if err := h.sandbox.LoseInstance(b.BackendID); err != nil {
		t.Fatal(err)
	}
	h.clock.Advance(time.Minute)
	c := created("key-c", "s3")
	if err := h.svc.Suspend(ctx, exec.ByID(c.ID)); err != nil {
		t.Fatal(err)
	}
	h.clock.Advance(time.Minute)
	d := created("key-d", "s4")
	h.sandbox.FailNext(sandboxfake.MethodDestroy, errDown)
	wantErr(t, h.svc.Destroy(ctx, d.ID), exec.ErrBackendUnavailable)
	h.clock.Advance(time.Minute)
	orphan := h.orphan(ctx, a, 2)
	h.clock.Advance(time.Minute)
	direct := func(labels map[string]string) sandbox.Sandbox {
		t.Helper()
		sb, err := h.sandbox.Create(ctx, sandbox.Declaration{Image: "img", Labels: labels})
		if err != nil {
			t.Fatal(err)
		}
		h.clock.Advance(time.Minute)
		return sb
	}
	foreign := direct(map[string]string{"team": "x"})
	parked := direct(nil)
	parkedAt := h.clock.Now()
	if err := h.sandbox.Suspend(ctx, parked.ID, sandbox.SuspendOptions{}); err != nil {
		t.Fatal(err)
	}
	h.clock.Advance(time.Minute)
	stray := direct(map[string]string{labelSandbox: string(ids.New[ids.SandboxID]()), callerLabelPrefix + "session": "s9"})
	a, b, c, d = getRecord(t, h.records, ctx, a.ID), getRecord(t, h.records, ctx, b.ID), getRecord(t, h.records, ctx, c.ID), getRecord(t, h.records, ctx, d.ID)

	wantA := exec.ListedSandbox{
		Record: exec.RecordValid, ID: a.ID, BackendID: a.BackendID, Project: a.Project, Kind: exec.KindSession,
		Labels: map[string]string{"session": "s1"}, State: exec.SandboxRunning, CreatedAt: a.CreatedAt, RunningSince: a.RunningSince,
	}
	wantOrphan := wantA
	wantOrphan.BackendID = orphan
	wantB := exec.ListedSandbox{
		Record: exec.RecordValid, ID: b.ID, BackendID: b.BackendID, Project: b.Project, Kind: exec.KindSession,
		Labels: map[string]string{"session": "s2"}, State: exec.SandboxSuspended, CreatedAt: b.CreatedAt,
		RunningSince: b.RunningSince, SuspendedAt: ptr(lostB),
	}
	wantStray := exec.ListedSandbox{
		Record: exec.RecordNone, BackendID: stray.ID, Labels: map[string]string{"session": "s9"},
		State: exec.SandboxRunning, CreatedAt: stray.CreatedAt, RunningSince: ptr(stray.CreatedAt),
	}

	t.Run("classification, labels, states and times", func(t *testing.T) {
		mark := h.trace.mark()
		got, err := h.svc.List(ctx, exec.ListQuery{})
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		wantTrace(t, h.trace.since(mark), []string{"sandbox.Ping", "sandbox.List", "sandbox.List"})
		wantListed(t, got, []exec.ListedSandbox{
			wantA,
			wantB,
			{
				Record: exec.RecordValid, ID: c.ID, BackendID: c.BackendID, Project: c.Project, Kind: exec.KindSession,
				Labels: map[string]string{"session": "s3"}, State: exec.SandboxSuspended, CreatedAt: c.CreatedAt,
				RunningSince: c.RunningSince, SuspendedAt: c.SuspendedAt,
			},
			{
				Record: exec.RecordDestroyed, ID: d.ID, BackendID: d.BackendID, Project: d.Project, Kind: exec.KindSession,
				Labels: map[string]string{"session": "s4"}, State: exec.SandboxRunning, CreatedAt: d.CreatedAt,
				RunningSince: d.RunningSince, DestroyedAt: d.DestroyedAt,
			},
			wantOrphan,
			{
				Record: exec.RecordNone, BackendID: foreign.ID, State: exec.SandboxRunning,
				CreatedAt: foreign.CreatedAt, RunningSince: ptr(foreign.CreatedAt),
			},
			{
				Record: exec.RecordNone, BackendID: parked.ID, State: exec.SandboxSuspended,
				CreatedAt: parked.CreatedAt, SuspendedAt: ptr(parkedAt),
			},
			wantStray,
		})
	})

	t.Run("label translation and project filter", func(t *testing.T) {
		cases := []struct {
			name string
			q    exec.ListQuery
			want []exec.ListedSandbox
		}{
			{"caller label", exec.ListQuery{Labels: map[string]string{"session": "s1"}}, []exec.ListedSandbox{wantA, wantOrphan}},
			{"project", exec.ListQuery{Project: a.Project}, []exec.ListedSandbox{wantA, wantOrphan}},
			{"project and label", exec.ListQuery{Project: b.Project, Labels: map[string]string{"session": "s2"}}, []exec.ListedSandbox{wantB}},
			{"project and another label", exec.ListQuery{Project: b.Project, Labels: map[string]string{"session": "s1"}}, nil},
			{"unrecorded", exec.ListQuery{Labels: map[string]string{"session": "s9"}}, []exec.ListedSandbox{wantStray}},
			{"exec's label key as a caller label", exec.ListQuery{Labels: map[string]string{labelProject: string(a.Project)}}, nil},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				got, err := h.svc.List(ctx, tc.q)
				if err != nil {
					t.Fatalf("List: %v", err)
				}
				wantListed(t, got, tc.want)
			})
		}
	})

	t.Run("paging over more than one page", func(t *testing.T) {
		h.cfg.Sandboxes = &tracedSandboxes{Sandboxes: &pagedSandboxes{Sandboxes: h.sandbox, limit: 3}, trace: h.trace}
		h.restart()
		mark := h.trace.mark()
		got, err := h.svc.List(ctx, exec.ListQuery{})
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		want := []string{a.BackendID, b.BackendID, c.BackendID, d.BackendID, orphan, foreign.ID, parked.ID, stray.ID}
		if g := backendIDs(got); strings.Join(g, " ") != strings.Join(want, " ") {
			t.Fatalf("listed %v, want %v", g, want)
		}
		wantTrace(t, h.trace.since(mark), []string{"sandbox.Ping", "sandbox.List", "sandbox.List", "sandbox.List", "sandbox.List"})
	})

	t.Run("unreachable backend", func(t *testing.T) {
		h.sandbox.SetUnreachable(true)
		defer h.sandbox.SetUnreachable(false)
		mark := h.trace.mark()
		got, err := h.svc.List(ctx, exec.ListQuery{})
		wantErr(t, err, exec.ErrBackendUnavailable)
		if got != nil {
			t.Fatalf("List = %v with the error", got)
		}
		wantTrace(t, h.trace.since(mark), []string{"sandbox.Ping"})
	})

	t.Run("failures", func(t *testing.T) {
		h.sandbox.FailNext(sandboxfake.MethodPing, errSpeedFailure)
		_, err := h.svc.List(ctx, exec.ListQuery{})
		wantErr(t, err, errBackendFailed)
		if strings.Contains(err.Error(), daemonPath) {
			t.Fatalf("error %q carries the sandbox module's text", err)
		}
		h.sandbox.FailNext(sandboxfake.MethodList, errDown)
		_, err = h.svc.List(ctx, exec.ListQuery{})
		wantErr(t, err, exec.ErrBackendUnavailable)
		h.records.FailNext("View", errCrash)
		_, err = h.svc.List(ctx, exec.ListQuery{})
		wantErr(t, err, errCrash)
	})

	t.Run("invalid queries", func(t *testing.T) {
		mark := h.trace.mark()
		for _, q := range []exec.ListQuery{{Project: "not-an-id"}, {Labels: map[string]string{"": "x"}}} {
			_, err := h.svc.List(ctx, q)
			if !errors.Is(err, exec.ErrInvalidRequest) {
				t.Fatalf("List(%+v) = %v, want ErrInvalidRequest", q, err)
			}
		}
		wantTrace(t, h.trace.since(mark), nil)
	})
}
