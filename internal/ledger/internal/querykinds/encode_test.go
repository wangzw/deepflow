package querykinds

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
)

type encInner struct {
	SubmissionID string
	Tip          ledger.Commit
}

type encBase struct{ CodeAdded int }

type encSample struct {
	encBase
	ID      ids.ItemID
	Kind    ledger.ItemKind
	At      time.Time
	Ptr     *encInner
	Items   []encInner
	Labels  map[string]int
	Payload ledger.Payload
	Ready   bool
	hidden  int
}

func toJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return string(b)
}

func TestEncodeValue(t *testing.T) {
	loc := time.FixedZone("x", 8*3600)
	v := encSample{
		encBase: encBase{CodeAdded: 3},
		ID:      "i1",
		Kind:    ledger.ItemUnit,
		At:      time.Date(2027, 1, 1, 8, 0, 0, 5, loc),
		Ptr:     &encInner{SubmissionID: "s1", Tip: "abc"},
		Items:   []encInner{{SubmissionID: "s2"}, {SubmissionID: "s3", Tip: "def"}},
		Labels:  map[string]int{"b": 2, "a": 1},
		Payload: ledger.Submitted{Submission: "s9"},
		Ready:   true,
		hidden:  7,
	}
	want := `{"at":"2027-01-01T00:00:00.000000005Z","code_added":3,"id":"i1",` +
		`"items":[{"submission_id":"s2","tip":""},{"submission_id":"s3","tip":"def"}],` +
		`"kind":"unit","labels":{"a":1,"b":2},"payload":{"submission":"s9"},` +
		`"ptr":{"submission_id":"s1","tip":"abc"},"ready":true}`
	if got := toJSON(t, encodeValue(v)); got != want {
		t.Errorf("struct:\n got %s\nwant %s", got, want)
	}
	if got, want := toJSON(t, encodeValue(&v.Items[1])), `{"submission_id":"s3","tip":"def"}`; got != want {
		t.Errorf("pointer: got %s want %s", got, want)
	}
	size := ledger.ChangeSize{Files: 2, CodeAdded: 5, GeneratedDeleted: 1}
	wantSize := `{"code_added":5,"code_deleted":0,"doc_added":0,"doc_deleted":0,"files":2,` +
		`"generated_added":0,"generated_deleted":1,"test_added":0,"test_deleted":0}`
	if got := toJSON(t, encodeValue(size)); got != wantSize {
		t.Errorf("size:\n got %s\nwant %s", got, wantSize)
	}
}

func TestEncodeZeroAndNil(t *testing.T) {
	got := toJSON(t, encodeValue(encSample{}))
	want := `{"at":null,"code_added":0,"id":"","items":[],"kind":"","labels":{},"payload":null,` +
		`"ptr":null,"ready":false}`
	if got != want {
		t.Errorf("zero struct:\n got %s\nwant %s", got, want)
	}
	if v := encodeValue(nil); v != nil {
		t.Errorf("nil: got %#v", v)
	}
	var none *ledger.IssueRef
	if v := encodeValue(none); v != nil {
		t.Errorf("nil pointer: got %#v", v)
	}
	if v := encodeValue(time.Time{}); v != nil {
		t.Errorf("zero time: got %#v", v)
	}
	if v := textOrNull(ids.ItemID("")); v != nil {
		t.Errorf("empty text: got %#v", v)
	}
	if v := textOrNull(ids.ItemID("i1")); v != "i1" {
		t.Errorf("text: got %#v", v)
	}
}

func TestSnakeCase(t *testing.T) {
	for in, want := range map[string]string{
		"ID":           "id",
		"SubmissionID": "submission_id",
		"CodeAdded":    "code_added",
		"IssueTexts":   "issue_texts",
		"Until":        "until",
		"HTTPServer":   "http_server",
	} {
		if got := snakeCase(in); got != want {
			t.Errorf("snakeCase(%q) = %q, want %q", in, got, want)
		}
	}
}
