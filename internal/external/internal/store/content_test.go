package store

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
)

// TestChangeContentRoundTrip checks that every field of the content survives
// Encode and DecodeChangeContent.
func TestChangeContentRoundTrip(t *testing.T) {
	want := ChangeContent{
		Issue:        &IssueContent{Ref: "acme/deepflow#12", URL: "https://github.com/acme/deepflow/issues/12"},
		Comment:      &CommentContent{ID: "IC_1", URL: "https://example.test/c/1", Author: "octocat", At: time.Date(2026, 12, 1, 1, 30, 0, 0, time.UTC)},
		CloseReason:  external.CloseReason("completed"),
		Branch:       "main",
		OldHead:      "a1",
		NewHead:      "b2",
		BranchGone:   true,
		TokenFailure: external.TokenRejected,
	}
	s, err := want.Encode()
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	got, err := DecodeChangeContent(s)
	if err != nil {
		t.Fatalf("decode %q: %v", s, err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("decoded = %+v, want %+v", got, want)
	}
}

// TestChangeContentEmpty checks that a content with no field set is written as
// "{}" and decodes to the zero value.
func TestChangeContentEmpty(t *testing.T) {
	s, err := ChangeContent{}.Encode()
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if s != "{}" {
		t.Errorf("empty content = %q, want {}", s)
	}
	got, err := DecodeChangeContent(s)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !reflect.DeepEqual(got, ChangeContent{}) {
		t.Errorf("decoded = %+v, want the zero value", got)
	}
	if _, err := DecodeChangeContent("not json"); err == nil {
		t.Error("decoding malformed content succeeded")
	}
}

// TestChangeMappingRoundTrip checks that ChangeOf gives back every field of a
// change from a row holding its columns and the content ContentOf mapped.
func TestChangeMappingRoundTrip(t *testing.T) {
	at := time.Date(2026, 12, 1, 9, 30, 0, 0, time.UTC)
	p := ids.ProjectID("p")
	issue := external.IssueRef{Ref: "acme/deepflow#12", URL: "https://github.com/acme/deepflow/issues/12"}
	for _, c := range []external.Change{
		{
			Number: 1, Project: p, Kind: external.ChangeIssueCommented, At: at, Issue: issue,
			Comment: &external.Comment{ID: "IC_1", URL: "https://example.test/c/1", Author: "octocat", At: at.Add(-time.Minute)},
		},
		{Number: 2, Project: p, Kind: external.ChangeIssueClosed, At: at, Issue: issue, CloseReason: external.CloseReason("completed")},
		{Number: 3, Project: p, Kind: external.ChangeBranchMoved, At: at, Branch: "main", OldHead: "a1", NewHead: "b2", BranchGone: true},
		{Number: 4, Project: p, Kind: external.ChangeTokenInvalid, At: at, TokenFailure: external.TokenRejected},
		{Number: 5, Project: p, Kind: external.ChangeTokenRestored, At: at},
	} {
		content, err := ContentOf(c).Encode()
		if err != nil {
			t.Fatalf("encode %s: %v", c.Kind, err)
		}
		row := ChangeRow{Number: c.Number, ProjectID: string(c.Project), Kind: string(c.Kind), AppendedAt: c.At, Content: content}
		got, err := ChangeOf(row)
		if err != nil {
			t.Fatalf("ChangeOf(%+v): %v", row, err)
		}
		if !reflect.DeepEqual(got, c) {
			t.Errorf("ChangeOf(%+v) = %+v, want %+v", row, got, c)
		}
	}
	if _, err := ChangeOf(ChangeRow{Number: 6, Content: "not json"}); err == nil {
		t.Error("ChangeOf a row with malformed content succeeded")
	}
}

// TestChangeContentDecodesStoreRow checks that a row the store wrote decodes
// with the exported codec.
func TestChangeContentDecodesStoreRow(t *testing.T) {
	s, f := openStore(t)
	p := ids.New[ids.ProjectID]()
	at := time.Date(2026, 12, 1, 9, 30, 0, 0, time.UTC)
	invalid := external.Change{Project: p, Kind: external.ChangeTokenInvalid, At: at, TokenFailure: external.TokenRejected}
	restored := external.Change{Project: p, Kind: external.ChangeTokenRestored, At: at}
	err := db.Transact(f.ctx, f.db.DB(), func(ctx context.Context, tx *gorm.DB) error {
		return s.appendChanges(ctx, tx, []external.Change{invalid, restored})
	})
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	rows := rowsOf[ChangeRow](t, f, f.ctx, "number")
	if len(rows) != 2 {
		t.Fatalf("rows = %+v, want 2", rows)
	}
	first, err := DecodeChangeContent(rows[0].Content)
	if err != nil {
		t.Fatalf("decode %q: %v", rows[0].Content, err)
	}
	if want := (ChangeContent{TokenFailure: external.TokenRejected}); !reflect.DeepEqual(first, want) {
		t.Errorf("token-invalid content = %+v, want %+v", first, want)
	}
	if rows[1].Content != "{}" {
		t.Errorf("token-restored content = %q, want {}", rows[1].Content)
	}
}
