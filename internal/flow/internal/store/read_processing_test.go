package store

import (
	"context"
	"errors"
	"slices"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// TestProcessingReads checks the reads of positions, the engine's own inputs
// and stall records.
func TestProcessingReads(t *testing.T) {
	tn := openTenants(t)
	ctx, s := tn.first, newStore(t, tn.db)
	seed(t, tn.db.WithContext(ctx),
		&positionRow{Position: Position{Project: projectB, Source: "ledger", Position: 7}},
		&positionRow{Position: Position{Project: projectA, Source: "train", Position: 3}},
		&positionRow{Position: Position{Project: projectA, Source: "agent", Position: 5}},
		&positionRow{Position: Position{Source: "assistant", Position: 1}},
		&inputRow{Input: Input{Project: projectA, Seq: 3, Kind: "timer", Identity: "id-a"}},
		&inputRow{Input: Input{Project: projectA, Seq: 1, Kind: "timer", Identity: "id-c"}},
		&inputRow{Input: Input{Project: projectA, Seq: 2, Kind: "delivery", Identity: "id-b"}},
		&inputRow{Input: Input{Project: projectA, Seq: 4, Kind: "delivery", Identity: "id-d"}},
		&inputRow{Input: Input{Project: projectB, Seq: 1, Kind: "timer", Identity: "id-a"}},
		&stallRow{Stall: Stall{Project: projectA, No: 2, Key: "key-b", Kind: "deferred"}},
		&stallRow{Stall: Stall{Project: projectA, No: 1, Key: "key-a", Kind: "deferred", ClearedAt: ptr(at(3))}},
		&stallRow{Stall: Stall{Project: projectA, No: 3, Key: "key-a", Kind: "failed"}},
		&stallRow{Stall: Stall{Project: projectB, No: 1, Key: "key-b", Kind: "failed"}},
		&stallRow{Stall: Stall{No: 1, Key: "key-c", Kind: "failed"}},
	)

	checkFilters(t, ctx, s.Positions, func(p Position) string { return string(p.Project) + "/" + p.Source }, []filterCase[[]ids.ProjectID]{
		{"every project", nil, []string{"/assistant", "project-a/agent", "project-a/train", "project-b/ledger"}},
		{"one project", []ids.ProjectID{projectA}, []string{"project-a/agent", "project-a/train"}},
		{"service level", []ids.ProjectID{""}, []string{"/assistant"}},
	})

	type page struct {
		project ids.ProjectID
		after   int64
		limit   int
	}
	inputs := func(ctx context.Context, tx *gorm.DB, p page) ([]Input, error) {
		return s.Inputs(ctx, tx, p.project, p.after, p.limit)
	}
	checkFilters(t, ctx, inputs, func(input Input) string { return projectNo(input.Project, input.Seq) }, []filterCase[page]{
		{"from the start", page{projectA, 0, 10}, []string{"project-a/1", "project-a/2", "project-a/3", "project-a/4"}},
		{"after one, at most two", page{projectA, 1, 2}, []string{"project-a/2", "project-a/3"}},
		{"after the last", page{projectA, 4, 10}, nil},
		{"another project", page{projectB, 0, 10}, []string{"project-b/1"}},
	})
	for _, limit := range []int{0, -1} {
		if _, err := s.Inputs(ctx, nil, projectA, 0, limit); !errors.Is(err, ErrInvalid) {
			t.Errorf("Inputs with limit %d: error %v, want ErrInvalid", limit, err)
		}
	}
	if input, err := s.Input(ctx, nil, projectA, 3); err != nil || input.Kind != "timer" || input.Identity != "id-a" {
		t.Errorf("Input(project-a, 3) = %+v, %v, want the timer input id-a", input, err)
	}
	for _, c := range []struct {
		project ids.ProjectID
		seq     int64
	}{{projectA, 9}, {projectB, 2}} {
		if _, err := s.Input(ctx, nil, c.project, c.seq); !errors.Is(err, ErrNotFound) {
			t.Errorf("Input(%s, %d): error %v, want ErrNotFound", c.project, c.seq, err)
		}
	}

	checkFilters(t, ctx, s.Stalls, func(st Stall) string { return projectNo(st.Project, st.No) }, []filterCase[StallFilter]{
		{"every stall", StallFilter{}, []string{"/1", "project-a/1", "project-a/2", "project-a/3", "project-b/1"}},
		{"present", StallFilter{PresentOnly: true}, []string{"/1", "project-a/2", "project-a/3", "project-b/1"}},
		{"key", StallFilter{Keys: []string{"key-a"}}, []string{"project-a/1", "project-a/3"}},
		{
			"project, present and key",
			StallFilter{Projects: []ids.ProjectID{projectA}, PresentOnly: true, Keys: []string{"key-a"}},
			[]string{"project-a/3"},
		},
		{"service level", StallFilter{Projects: []ids.ProjectID{""}}, []string{"/1"}},
	})
}

// streamCase is one read of a stream: the position to read after, the limit,
// the keys of the records it must return in order, and the last position it
// must return.
type streamCase struct {
	after int64
	limit int
	want  []string
	last  int64
}

// checkStream reads each case with read and compares the keys and the last
// position.
func checkStream[Rec any](t *testing.T, name string, read func(after int64, limit int) ([]Rec, int64, error),
	keyOf func(Rec) string, cases []streamCase,
) {
	t.Helper()
	for _, c := range cases {
		recs, last, err := read(c.after, c.limit)
		if err != nil {
			t.Errorf("%s after %d, limit %d: %v", name, c.after, c.limit, err)
			continue
		}
		got := make([]string, len(recs))
		for i, r := range recs {
			got[i] = keyOf(r)
		}
		if !slices.Equal(got, c.want) || last != c.last {
			t.Errorf("%s after %d, limit %d: got %q and %d, want %q and %d", name, c.after, c.limit, got, last, c.want, c.last)
		}
	}
	for _, limit := range []int{0, -1} {
		if _, _, err := read(0, limit); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s with limit %d: error %v, want ErrInvalid", name, limit, err)
		}
	}
}

// TestControlResultsFilter checks that control results are selected by
// project, kind and finality, in position order.
func TestControlResultsFilter(t *testing.T) {
	tn := openTenants(t)
	ctx, s := tn.first, newStore(t, tn.db)
	seed(t, tn.db.WithContext(ctx),
		&controlResultRow{ControlResult: ControlResult{ID: "res-d", Project: projectB, Kind: "cancel-unit", Final: true, Position: 4}},
		&controlResultRow{ControlResult: ControlResult{ID: "res-a", Project: projectA, Kind: "cancel-unit", Final: true, Position: 1}},
		&controlResultRow{ControlResult: ControlResult{ID: "res-b", Project: projectA, Kind: "cancel-unit", Position: 2}},
		&controlResultRow{ControlResult: ControlResult{ID: "res-c", Project: projectA, Kind: "tell-session", Final: true, Position: 3}},
		&controlResultRow{ControlResult: ControlResult{ID: "res-e", Kind: "set-policy", Final: true, Position: 5}},
	)

	id := func(c ControlResult) string { return string(c.ID) }
	checkFilters(t, ctx, s.ControlResults, id, []filterCase[ControlResultFilter]{
		{"every result", ControlResultFilter{}, []string{"res-a", "res-b", "res-c", "res-d", "res-e"}},
		{"one project", ControlResultFilter{Projects: []ids.ProjectID{projectA}}, []string{"res-a", "res-b", "res-c"}},
		{"service level", ControlResultFilter{Projects: []ids.ProjectID{""}}, []string{"res-e"}},
		{"two projects", ControlResultFilter{Projects: []ids.ProjectID{projectB, projectA}}, []string{"res-a", "res-b", "res-c", "res-d"}},
		{"a kind", ControlResultFilter{Kinds: []string{"cancel-unit"}}, []string{"res-a", "res-b", "res-d"}},
		{"two kinds", ControlResultFilter{Kinds: []string{"tell-session", "set-policy"}}, []string{"res-c", "res-e"}},
		{"final only", ControlResultFilter{FinalOnly: true}, []string{"res-a", "res-c", "res-d", "res-e"}},
		{"project, kind and final", ControlResultFilter{Projects: []ids.ProjectID{projectA}, Kinds: []string{"cancel-unit"}, FinalOnly: true}, []string{"res-a"}},
		{"empty project list", ControlResultFilter{Projects: []ids.ProjectID{}}, nil},
		{"empty kind list", ControlResultFilter{Kinds: []string{}}, nil},
	})
	if got, err := s.ControlResults(tn.second, nil, ControlResultFilter{}); err != nil || len(got) != 0 {
		t.Errorf("ControlResults in a tenant without rows = %+v, %v, want none", got, err)
	}
}

// TestResultAndReplyStreams checks that control results and replies are read
// after a position in position order, each as it is now, with the last
// position returned, and that the largest positions are those of the tenant.
func TestResultAndReplyStreams(t *testing.T) {
	tn := openTenants(t)
	ctx, s := tn.first, newStore(t, tn.db)
	h := tn.db.WithContext(ctx)
	seed(t, h,
		&controlResultRow{ControlResult: ControlResult{ID: "res-c", Kind: "pause", Outcome: "waiting", Position: 1}},
		&controlResultRow{ControlResult: ControlResult{ID: "res-a", Project: projectA, Kind: "tell", Position: 2}},
		&controlResultRow{ControlResult: ControlResult{ID: "res-b", Project: projectB, Kind: "pause", Position: 3}},
		ptr(newDeliveryRow(Delivery{Project: projectA, Kind: "words", Ref: "w-c", Reply: &Reply{Text: "second", At: at(2), Position: 2}})),
		ptr(newDeliveryRow(Delivery{Project: projectB, Kind: "words", Ref: "w-a", Reply: &Reply{Text: "first", At: at(1), Position: 1}})),
		ptr(newDeliveryRow(Delivery{Project: projectA, Kind: "words", Ref: "w-b"})),
		ptr(newDeliveryRow(Delivery{Project: projectA, Kind: "words", Ref: "w-d", Reply: &Reply{Text: "third", By: "engine", At: at(3), Position: 3}})),
	)
	// Later changes: res-c moves to a new position, and w-c is delivered
	// without its reply changing.
	if err := h.Model(&controlResultRow{}).Where("id = ?", "res-c").
		Updates(map[string]any{"outcome": "done", "position": 4}).Error; err != nil {
		t.Fatalf("change res-c: %v", err)
	}
	if err := h.Model(&deliveryRow{}).Where("ref = ?", "w-c").Update("status", "delivered").Error; err != nil {
		t.Fatalf("change w-c: %v", err)
	}

	results := func(after int64, limit int) ([]ControlResult, int64, error) {
		return s.ControlResultsAfter(ctx, nil, after, limit)
	}
	result := func(c ControlResult) string { return string(c.ID) + ":" + c.Outcome }
	checkStream(t, "ControlResultsAfter", results, result, []streamCase{
		{0, 10, []string{"res-a:", "res-b:", "res-c:done"}, 4},
		{2, 10, []string{"res-b:", "res-c:done"}, 4},
		{0, 2, []string{"res-a:", "res-b:"}, 3},
		{4, 10, nil, 4},
		{7, 10, nil, 7},
	})
	replies := func(after int64, limit int) ([]Delivery, int64, error) { return s.RepliesAfter(ctx, nil, after, limit) }
	reply := func(d Delivery) string { return d.Ref + ":" + d.Status + ":" + d.Reply.Text }
	checkStream(t, "RepliesAfter", replies, reply, []streamCase{
		{0, 10, []string{"w-a::first", "w-c:delivered:second", "w-d::third"}, 3},
		{1, 1, []string{"w-c:delivered:second"}, 2},
		{3, 10, nil, 3},
		{-1, 10, []string{"w-a::first", "w-c:delivered:second", "w-d::third"}, 3},
	})

	for _, c := range []struct {
		name string
		read func(context.Context, *gorm.DB) (int64, error)
		want int64
	}{
		{"ControlPosition", s.ControlPosition, 4},
		{"ReplyPosition", s.ReplyPosition, 3},
	} {
		if got, err := c.read(ctx, nil); got != c.want || err != nil {
			t.Errorf("%s = %d, %v, want %d", c.name, got, err, c.want)
		}
		if got, err := c.read(tn.second, nil); got != 0 || err != nil {
			t.Errorf("%s in a tenant without rows = %d, %v, want 0", c.name, got, err)
		}
	}
	if c, err := s.ControlResult(ctx, nil, "res-b"); err != nil || c.Project != projectB || c.Position != 3 {
		t.Errorf("ControlResult(res-b) = %+v, %v, want project-b's at position 3", c, err)
	}
	if _, err := s.ControlResult(ctx, nil, "res-x"); !errors.Is(err, ErrNotFound) {
		t.Errorf("ControlResult(res-x): error %v, want ErrNotFound", err)
	}
}
