package store

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// TestPositionMovesForwardOnly checks that SetPosition inserts a position,
// moves it forward, and refuses a smaller one with ErrConflict.
func TestPositionMovesForwardOnly(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	for _, p := range []Position{
		{Project: projectB, Source: "ledger", Position: 5, UpdatedAt: at(1)},
		{Project: projectA, Source: "ledger", Position: 2, UpdatedAt: at(1)},
		{Project: projectB, Source: "ledger", Position: 9, UpdatedAt: at(2)},
		{Project: projectB, Source: "ledger", Position: 9, UpdatedAt: at(3)},
		{Project: projectB, Source: "agent", Position: 1, UpdatedAt: at(3)},
	} {
		if err := putIn(tn.first, s, s.SetPosition, p); err != nil {
			t.Fatalf("SetPosition %+v: %v", p, err)
		}
	}
	err := putIn(tn.first, s, s.SetPosition, Position{Project: projectB, Source: "ledger", Position: 8, UpdatedAt: at(4)})
	if !errors.Is(err, ErrConflict) {
		t.Errorf("SetPosition below the stored one: %v, want ErrConflict", err)
	}
	want := []Position{
		{Project: projectA, Source: "ledger", Position: 2, UpdatedAt: at(1)},
		{Project: projectB, Source: "agent", Position: 1, UpdatedAt: at(3)},
		{Project: projectB, Source: "ledger", Position: 9, UpdatedAt: at(3)},
	}
	if got, err := s.Positions(tn.first, nil, nil); err != nil || !sameRecord(got, want) {
		t.Errorf("Positions: %+v, %v; want %+v", got, err, want)
	}
}

// TestInputDedupAndOrder checks that inputs are numbered in each project in
// the order they are added and that an input added again by kind and identity
// comes back as first added, with false and without a change.
func TestInputDedupAndOrder(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	input := func(project ids.ProjectID, kind, identity, payload string) Input {
		return Input{Project: project, Kind: kind, Identity: identity, Payload: json.RawMessage(payload), At: at(1)}
	}
	for _, c := range []struct {
		in  Input
		seq int64
	}{
		{input(projectB, "timer", "id-c", `{"n":1}`), 1},
		{input(projectA, "timer", "id-c", `{"n":2}`), 1},
		{input(projectB, "delivery", "id-c", `{"n":3}`), 2},
		{input(projectB, "timer", "id-a", `{"n":4}`), 3},
	} {
		if got, added, err := addIn(tn.first, s, s.AddInput, c.in); err != nil || !added || got.Seq != c.seq {
			t.Fatalf("AddInput %s %s in %s: number %d, %t, %v; want %d", c.in.Kind, c.in.Identity, c.in.Project, got.Seq, added, err, c.seq)
		}
	}
	first := input(projectB, "timer", "id-c", `{"n":1}`)
	first.Seq = 1
	got, added, err := addIn(tn.first, s, s.AddInput, input(projectB, "timer", "id-c", `{"n":5}`))
	if err != nil || added || !sameRecord(got, first) {
		t.Errorf("AddInput again: %+v, %t, %v; want the first input and false", got, added, err)
	}
	checkSeq(t, "after the repeated input", s, 4)
	ins, err := s.Inputs(tn.first, nil, projectB, 0, 10)
	if seqs := numbers(ins, func(in Input) int64 { return in.Seq }); err != nil || !slices.Equal(seqs, []int64{1, 2, 3}) {
		t.Errorf("inputs of %s: %v, %v; want [1 2 3]", projectB, seqs, err)
	}
}

// TestStallPresentPerKey checks that a project has at most one present stall
// per key, that clearing frees the key, and that clearing without a present
// stall reports false.
func TestStallPresentPerKey(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	stall := Stall{
		Project: projectA, Key: "key-a", Kind: "deferred", Object: unitObject("unit-a"), Situation: "the input fails",
		Deferred: &InputRef{Source: "ledger", Project: projectA, Position: 7}, Affected: []ids.ItemID{"unit-c", "unit-b"},
		RecordedAt: at(1),
	}
	want := stall
	want.No = 1
	if got, added, err := addIn(tn.first, s, s.AddStall, stall); err != nil || !added || !sameRecord(got, want) {
		t.Fatalf("AddStall: %+v, %t, %v; want stall 1", got, added, err)
	}
	other := Stall{Project: projectA, Key: "key-a", Kind: "failed", RecordedAt: at(2)}
	if got, added, err := addIn(tn.first, s, s.AddStall, other); err != nil || added || !sameRecord(got, want) {
		t.Errorf("AddStall with a present key: %+v, %t, %v; want stall 1 and false", got, added, err)
	}
	clear := func(key string, when time.Time) (bool, error) {
		return inTx(tn.first, s, func(ctx context.Context, tx *gorm.DB) (bool, error) {
			return s.ClearStall(ctx, tx, projectA, key, when)
		})
	}
	if cleared, err := clear("key-a", at(3)); err != nil || !cleared {
		t.Errorf("ClearStall: %t, %v; want true", cleared, err)
	}
	if cleared, err := clear("key-a", at(4)); err != nil || cleared {
		t.Errorf("ClearStall without a present stall: %t, %v; want false", cleared, err)
	}
	checkSeq(t, "after adding, repeating and clearing twice", s, 2)
	if got, added, err := addIn(tn.first, s, s.AddStall, other); err != nil || !added || got.No != 2 {
		t.Errorf("AddStall after clearing: %+v, %t, %v; want stall 2", got, added, err)
	}
	got, err := s.Stalls(tn.first, nil, StallFilter{Keys: []string{"key-a"}})
	want.ClearedAt = ptr(at(3))
	if err != nil || len(got) != 2 || !sameRecord(got[0], want) || got[1].ClearedAt != nil {
		t.Errorf("Stalls: %+v, %v; want the cleared stall 1 and the present stall 2", got, err)
	}
}

// TestControlResultPositions checks that control results get the tenant's
// positions in the order they change, that a repeated ID returns the first
// result, and that PutControlResult keeps CreatedAt and gives a larger
// position.
func TestControlResultPositions(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	result := func(id ids.IdempotencyKey, project ids.ProjectID, step string, minute int) ControlResult {
		return ControlResult{
			ID: id, Project: project, Words: "pause it", Kind: "pause", Request: json.RawMessage(`{}`), Step: step,
			CreatedAt: at(minute), UpdatedAt: at(minute),
		}
	}
	for _, c := range []struct {
		rec      ControlResult
		position int64
	}{{result("res-b", projectA, "accepted", 1), 1}, {result("res-a", projectB, "accepted", 2), 2}} {
		if got, added, err := addIn(tn.first, s, s.AddControlResult, c.rec); err != nil || !added || got.Position != c.position {
			t.Fatalf("AddControlResult %s: position %d, %t, %v; want %d", c.rec.ID, got.Position, added, err, c.position)
		}
	}
	if got, added, err := addIn(tn.first, s, s.AddControlResult, result("res-b", projectA, "done", 3)); err != nil || added ||
		got.Position != 1 || got.Step != "accepted" {
		t.Errorf("AddControlResult again: %+v, %t, %v; want the first result and false", got, added, err)
	}
	done := result("res-b", projectA, "done", 4)
	done.Final, done.Outcome, done.Result = true, "paused", json.RawMessage(`{"paused":true}`)
	got, err := inTx(tn.first, s, func(ctx context.Context, tx *gorm.DB) (ControlResult, error) {
		return s.PutControlResult(ctx, tx, done)
	})
	want := done
	want.CreatedAt, want.Position = at(1), 3
	if err != nil || !sameRecord(got, want) {
		t.Errorf("PutControlResult: %+v, %v; want %+v", got, err, want)
	}
	recs, last, err := s.ControlResultsAfter(tn.first, nil, 1, 10)
	if err != nil || last != 3 || len(recs) != 2 || recs[0].ID != "res-a" || !sameRecord(recs[1], want) {
		t.Errorf("ControlResultsAfter 1: %+v, %d, %v; want res-a and res-b as put, up to 3", recs, last, err)
	}
	_, err = inTx(tn.first, s, func(ctx context.Context, tx *gorm.DB) (ControlResult, error) {
		return s.PutControlResult(ctx, tx, result("res-x", projectA, "done", 5))
	})
	if !errors.Is(err, ErrNotFound) {
		t.Errorf("PutControlResult of an unknown result: %v, want ErrNotFound", err)
	}
	if got, _, err := addIn(tn.second, s, s.AddControlResult, result("res-c", projectA, "accepted", 1)); err != nil || got.Position != 1 {
		t.Errorf("AddControlResult in another tenant: position %d, %v; want 1", got.Position, err)
	}
}

// TestPruneControlResults checks that pruning deletes exactly the project's
// final results updated before the cutoff, the project's newest included when
// the tenant's newest belongs to another project.
func TestPruneControlResults(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	result := func(id ids.IdempotencyKey, project ids.ProjectID, final bool, minute int, position int64) *controlResultRow {
		return &controlResultRow{ControlResult: ControlResult{
			ID: id, Project: project, Kind: "pause", Final: final, CreatedAt: at(0), UpdatedAt: at(minute), Position: position,
		}}
	}
	seed(t, tn.db.WithContext(tn.first),
		result("res-e", projectA, true, 1, 1),
		result("res-d", projectA, true, 5, 2),
		result("res-c", projectA, false, 1, 3),
		result("res-b", projectB, true, 1, 5),
		result("res-a", projectA, true, 2, 4),
	)
	record := func(control ids.IdempotencyKey, position int64) *controlRecordRow {
		return &controlRecordRow{ControlRecord: ControlRecord{
			Position: position, Control: control, Project: projectA, ControlKind: "pause", Kind: "recorded", Target: "t",
			Outcome: "applied", At: at(1),
		}}
	}
	seed(t, tn.db.WithContext(tn.first),
		record("res-e", 1), record("res-a", 2), record("res-d", 3), record("res-c", 4), record("res-b", 5), record("res-a", 6))
	prune := func() (int, error) {
		return inTx(tn.first, s, func(ctx context.Context, tx *gorm.DB) (int, error) {
			return s.PruneControlResults(ctx, tx, projectA, at(5))
		})
	}
	if n, err := prune(); err != nil || n != 2 {
		t.Errorf("PruneControlResults: %d, %v; want 2", n, err)
	}
	if n, err := prune(); err != nil || n != 0 {
		t.Errorf("PruneControlResults again: %d, %v; want 0", n, err)
	}
	checkSeq(t, "after pruning twice", s, 1)
	records, _, err := s.ControlRecordsAfter(tn.first, nil, 0, 10)
	var kept []int64
	for _, r := range records {
		kept = append(kept, r.Position)
	}
	if want := []int64{3, 4, 5, 6}; err != nil || !slices.Equal(kept, want) {
		t.Errorf("control record positions left: %v, %v; want %v (the pruned controls' records gone, the tail kept)", kept, err, want)
	}
	recs, _, err := s.ControlResultsAfter(tn.first, nil, 0, 10)
	left := make([]ids.IdempotencyKey, len(recs))
	for i, r := range recs {
		left[i] = r.ID
	}
	if want := []ids.IdempotencyKey{"res-d", "res-c", "res-b"}; err != nil || !slices.Equal(left, want) {
		t.Errorf("control results left: %v, %v; want %v", left, err, want)
	}
}

// TestPruneControlResultsTwice checks that the control record kept by one
// pruning because it was the tenant's newest goes at the next pruning once a
// newer record exists and its control result is gone.
func TestPruneControlResultsTwice(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	seed(t, tn.db.WithContext(tn.first),
		&controlResultRow{ControlResult: ControlResult{
			ID: "res-a", Project: projectA, Kind: "pause", Final: true, CreatedAt: at(0), UpdatedAt: at(1), Position: 1,
		}},
		&controlResultRow{ControlResult: ControlResult{
			ID: "res-b", Project: projectA, Kind: "pause", Final: true, CreatedAt: at(0), UpdatedAt: at(1), Position: 2,
		}},
	)
	record := func(control ids.IdempotencyKey, position int64) *controlRecordRow {
		return &controlRecordRow{ControlRecord: ControlRecord{
			Position: position, Control: control, Project: projectA, ControlKind: "pause", Kind: "recorded", Target: "t",
			Outcome: "applied", At: at(1),
		}}
	}
	seed(t, tn.db.WithContext(tn.first), record("res-b", 1), record("res-a", 2))
	prune := func() {
		t.Helper()
		if _, err := inTx(tn.first, s, func(ctx context.Context, tx *gorm.DB) (int, error) {
			return s.PruneControlResults(ctx, tx, projectA, at(5))
		}); err != nil {
			t.Fatalf("PruneControlResults: %v", err)
		}
	}
	positions := func() []int64 {
		t.Helper()
		records, _, err := s.ControlRecordsAfter(tn.first, nil, 0, 10)
		if err != nil {
			t.Fatalf("ControlRecordsAfter: %v", err)
		}
		var got []int64
		for _, r := range records {
			got = append(got, r.Position)
		}
		return got
	}
	prune()
	if want := []int64{1, 2}; !slices.Equal(positions(), want) {
		t.Errorf("record positions after the first pruning: %v; want %v (the tail kept)", positions(), want)
	}
	seed(t, tn.db.WithContext(tn.first), record("res-b", 3))
	prune()
	if want := []int64{1, 3}; !slices.Equal(positions(), want) {
		t.Errorf("record positions after the second pruning: %v; want %v (the row kept before, its result gone, removed)", positions(), want)
	}
}

// TestPruneKeepsNewestControlResult checks that pruning keeps the tenant's
// control result with the largest position, so that ControlPosition does not
// go back, a control result added afterwards gets a larger position, and a
// reader going on from the last position it saw finds that result.
func TestPruneKeepsNewestControlResult(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	seeded := []ids.IdempotencyKey{"res-c", "res-b", "res-a"}
	n := int64(len(seeded))
	for i, id := range seeded {
		seed(t, tn.db.WithContext(tn.first), &controlResultRow{ControlResult: ControlResult{
			ID: id, Project: projectA, Kind: "pause", Final: true, CreatedAt: at(0), UpdatedAt: at(1), Position: int64(i) + 1,
		}})
	}
	pruned, err := inTx(tn.first, s, func(ctx context.Context, tx *gorm.DB) (int, error) {
		return s.PruneControlResults(ctx, tx, projectA, at(5))
	})
	if err != nil || int64(pruned) != n-1 {
		t.Errorf("PruneControlResults: %d, %v; want %d", pruned, err, n-1)
	}
	position, err := s.ControlPosition(tn.first, nil)
	if err != nil || position != n {
		t.Errorf("ControlPosition after pruning: %d, %v; want %d", position, err, n)
	}
	added, _, err := addIn(tn.first, s, s.AddControlResult, ControlResult{
		ID: "res-new", Project: projectA, Kind: "pause", CreatedAt: at(6), UpdatedAt: at(6),
	})
	if err != nil || added.Position != n+1 {
		t.Errorf("AddControlResult after pruning: position %d, %v; want %d", added.Position, err, n+1)
	}
	recs, last, err := s.ControlResultsAfter(tn.first, nil, n, 10)
	if err != nil || len(recs) != 1 || recs[0].ID != "res-new" || last != n+1 {
		t.Errorf("ControlResultsAfter %d: %d results up to %d, %v; want res-new at %d", n, len(recs), last, err, n+1)
	}
}

// TestDemandProcessingWritesValidate checks that every write of requirements,
// grants, directives, reports, policies, dispatch stops, inputs, stalls and
// control results refuses a record without a required field, with an empty
// list entry or with a JSON field that is not JSON, naming the field and
// writing nothing.
func TestDemandProcessingWritesValidate(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	req := Requirement{ID: "req-a", Project: projectA, Words: "build it", Control: "control-a", SubmittedAt: at(1)}
	grant := Grant{ID: "grant-a", Project: projectA, Words: "may publish", Source: "user", GrantedAt: at(1)}
	directive := Directive{ID: "directive-a", Project: projectA, Words: "keep commits small", AddedAt: at(1)}
	report := Report{ID: "rep-a", Project: projectA, FromProject: projectB, Progress: "received", ReceivedAt: at(1), UpdatedAt: at(1)}
	stop := DispatchStop{Project: projectA, No: 1, Reason: "budget", StartedAt: at(1)}
	input := Input{Project: projectA, Kind: "timer", Identity: "id-a", At: at(1)}
	stall := Stall{Project: projectA, Key: "key-a", Kind: "failed", RecordedAt: at(1)}
	result := ControlResult{ID: "res-a", Kind: "pause", CreatedAt: at(1), UpdatedAt: at(1)}
	cases := slices.Concat(
		missing(withoutAdded(s.AddRequirement), req, "ID", "Project", "Control", "Words"),
		missing(withoutAdded(s.AddGrant), grant, "ID", "Project", "Words", "Source"),
		missing(withoutAdded(s.AddDirective), directive, "ID", "Project", "Words"),
		missing(s.PutReport, report, "ID", "Project", "FromProject", "Progress"),
		notJSON(s.PutReport, report, "KnownItems", "Conclusion", "UserAnswer"),
		[]invalidCase{{"Report.Basis", func(ctx context.Context, tx *gorm.DB) error {
			r := report
			r.Basis = []ids.DecisionID{"dec-a", ""}
			return s.PutReport(ctx, tx, r)
		}}},
		notJSON(s.PutPolicy, Policy{Project: projectA, UpdatedAt: at(1)}, "Document"),
		missing(withoutRecord(s.StartDispatchStop), stop, "Project", "Reason"),
		missing(s.PutDispatchStop, stop, "Project", "Reason"),
		missing(withoutAdded(s.AddInput), input, "Kind", "Identity"),
		notJSON(withoutAdded(s.AddInput), input, "Payload"),
		missing(withoutAdded(s.AddStall), stall, "Key", "Kind"),
		missing(withoutAdded(s.AddControlResult), result, "ID", "Kind"),
		notJSON(withoutAdded(s.AddControlResult), result, "Request", "Result"),
		missing(withoutRecord(s.PutControlResult), result, "ID", "Kind"),
		notJSON(withoutRecord(s.PutControlResult), result, "Request", "Result"),
	)
	for _, c := range cases {
		err := s.Transact(tn.first, c.write)
		if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), c.field) {
			t.Errorf("%s: %v, want ErrInvalid naming it", c.field, err)
		}
	}
	checkSeq(t, "after the refused writes", s, 0)
}

// invalidCase is a write of a record that is invalid in field, named as
// <record type>.<field>.
type invalidCase struct {
	field string
	write func(ctx context.Context, tx *gorm.DB) error
}

// missing returns a case for each of the named fields of base: write with
// base, that field set to its zero value.
func missing[Rec any](write func(context.Context, *gorm.DB, Rec) error, base Rec, names ...string) []invalidCase {
	return changed(write, base, names, func(f reflect.Value) { f.SetZero() })
}

// notJSON returns a case for each of the named json.RawMessage fields of
// base: write with base, that field set to text that is not JSON.
func notJSON[Rec any](write func(context.Context, *gorm.DB, Rec) error, base Rec, names ...string) []invalidCase {
	return changed(write, base, names, func(f reflect.Value) { f.SetBytes([]byte(`{"open":`)) })
}

func changed[Rec any](write func(context.Context, *gorm.DB, Rec) error, base Rec, names []string,
	set func(reflect.Value),
) []invalidCase {
	out := make([]invalidCase, len(names))
	for i, name := range names {
		rec := base
		v := reflect.ValueOf(&rec).Elem()
		set(v.FieldByName(name))
		out[i] = invalidCase{
			field: v.Type().Name() + "." + name,
			write: func(ctx context.Context, tx *gorm.DB) error { return write(ctx, tx, rec) },
		}
	}
	return out
}

func withoutAdded[Rec any](add func(context.Context, *gorm.DB, Rec) (Rec, bool, error)) func(context.Context, *gorm.DB, Rec) error {
	return func(ctx context.Context, tx *gorm.DB, rec Rec) error {
		_, _, err := add(ctx, tx, rec)
		return err
	}
}

func withoutRecord[Rec any](put func(context.Context, *gorm.DB, Rec) (Rec, error)) func(context.Context, *gorm.DB, Rec) error {
	return func(ctx context.Context, tx *gorm.DB, rec Rec) error {
		_, err := put(ctx, tx, rec)
		return err
	}
}

// TestPruneKeepsAnsweredTells checks that pruning keeps a final tell result
// whose words delivery has a reply, however old, and still deletes a tell
// without a reply, an answered delivery of another kind, and other results.
func TestPruneKeepsAnsweredTells(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	result := func(id ids.IdempotencyKey, kind string, position int64) *controlResultRow {
		return &controlResultRow{ControlResult: ControlResult{
			ID: id, Project: projectA, Kind: kind, Final: true, CreatedAt: at(0), UpdatedAt: at(1), Position: position,
		}}
	}
	delivery := func(kind string, ref ids.IdempotencyKey, replied bool) *deliveryRow {
		d := Delivery{Project: projectA, Kind: kind, Ref: string(ref), CreatedAt: at(0), UpdatedAt: at(1)}
		if replied {
			d.Reply = &Reply{Text: "answer", At: at(2), Position: int64(len(ref))}
		}
		row := newDeliveryRow(d)
		return &row
	}
	seed(t, tn.db.WithContext(tn.first),
		result("tell-answered", "tell-session", 1),
		result("tell-unanswered", "tell-session", 2),
		result("pause", "pause", 3),
		result("other-kind-reply", "pause", 4),
		result("newest", "pause", 5),
		delivery("words", "tell-answered", true),
		delivery("words", "tell-unanswered", false),
		delivery("question", "other-kind-reply", true),
	)
	pruned, err := inTx(tn.first, s, func(ctx context.Context, tx *gorm.DB) (int, error) {
		return s.PruneControlResults(ctx, tx, projectA, at(5))
	})
	if err != nil || pruned != 3 {
		t.Errorf("PruneControlResults: %d, %v; want 3", pruned, err)
	}
	recs, _, err := s.ControlResultsAfter(tn.first, nil, 0, 10)
	left := make([]ids.IdempotencyKey, len(recs))
	for i, r := range recs {
		left[i] = r.ID
	}
	if want := []ids.IdempotencyKey{"tell-answered", "newest"}; err != nil || !slices.Equal(left, want) {
		t.Errorf("control results left: %v, %v; want %v", left, err, want)
	}
}
