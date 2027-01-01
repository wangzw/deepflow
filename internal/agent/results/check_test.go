package results

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/agent/results/kinds/kindstest"
)

// The test-only catalog: three kinds whose schemas are written here, so that
// the tests of Check do not depend on the registered kinds.

type testNote struct {
	kinds.Envelope
	Title string   `json:"title"`
	Count int64    `json:"count,omitempty"`
	Tags  []string `json:"tags,omitempty"`
}

func (*testNote) ResultKind() kinds.Name { return "test.note" }

type testReply struct {
	kinds.Envelope
}

func (*testReply) ResultKind() kinds.Name { return "test.reply" }

type testEntry struct {
	Ref  string `json:"ref"`
	Text string `json:"text"`
}

type testList struct {
	kinds.Envelope
	Entries []testEntry `json:"entries"`
}

func (*testList) ResultKind() kinds.Name { return "test.list" }

const testReplies = `{"type": "array", "items": {"type": "object", "additionalProperties": false,
	"required": ["to", "text"],
	"properties": {"to": {"type": "string", "minLength": 1}, "text": {"type": "string", "minLength": 1}}}}`

var testSpecs = map[kinds.Name]kinds.Spec{
	"test.note": {
		Name: "test.note",
		Schema: json.RawMessage(`{"type": "object", "additionalProperties": false, "required": ["kind", "title"],
			"properties": {
				"kind": {"type": "string", "const": "test.note"},
				"replies": ` + testReplies + `,
				"title": {"type": "string", "minLength": 1},
				"count": {"type": "integer", "minimum": 1, "maximum": 9007199254740991},
				"tags": {"type": "array", "items": {"type": "string", "minLength": 1}}}}`),
		New: func() kinds.Result { return new(testNote) },
	},
	"test.reply": {
		Name: "test.reply",
		Schema: json.RawMessage(`{"type": "object", "additionalProperties": false, "required": ["kind", "replies"],
			"properties": {
				"kind": {"type": "string", "const": "test.reply"},
				"replies": {"minItems": 1, "allOf": [` + testReplies + `]}}}`),
		RepliesRequired: true,
		New:             func() kinds.Result { return new(testReply) },
	},
	"test.list": {
		Name: "test.list",
		Schema: json.RawMessage(`{"type": "object", "additionalProperties": false, "required": ["kind", "entries"],
			"properties": {
				"kind": {"type": "string", "const": "test.list"},
				"replies": ` + testReplies + `,
				"entries": {"type": "array", "minItems": 1, "items": {"type": "object", "additionalProperties": false,
					"required": ["ref", "text"],
					"properties": {"ref": {"type": "string", "pattern": "^[a-z]+$"}, "text": {"type": "string", "minLength": 1}}}}}}`),
		New: func() kinds.Result { return new(testList) },
	},
}

var testCatalog = catalog{
	lookup: func(n kinds.Name) (kinds.Spec, bool) {
		s, ok := testSpecs[n]
		return s, ok
	},
	decode: func(data []byte) (kinds.Result, error) {
		var env kinds.Envelope
		if err := json.Unmarshal(data, &env); err != nil {
			return nil, err
		}
		res := testSpecs[env.Kind].New()
		if err := json.Unmarshal(data, res); err != nil {
			return nil, err
		}
		if l, ok := res.(*testList); ok {
			for i, e := range l.Entries {
				for j := range i {
					if l.Entries[j].Ref == e.Ref {
						ptr := fmt.Sprintf("/entries/%d/ref", i)
						return nil, &kinds.PointerError{Pointer: ptr, Err: fmt.Errorf("%w: %s: ref %q repeats /entries/%d/ref", kinds.ErrMalformed, ptr, e.Ref, j)}
					}
				}
			}
		}
		return res, nil
	},
}

var allTestKinds = []string{"test.list", "test.note", "test.reply"}

// problemsOf returns the problems of err, failing the test unless it is an
// *InvalidError.
func problemsOf(t *testing.T, err error) []Problem {
	t.Helper()
	var ie *InvalidError
	if !errors.As(err, &ie) {
		t.Fatalf("error %v, want an *InvalidError", err)
	}
	return ie.Problems
}

// checkProblems runs the test catalog's Check and compares its problems with
// want.
func checkProblems(t *testing.T, allowed []string, doc string, want ...Problem) {
	t.Helper()
	_, err := testCatalog.check(allowed, []byte(doc))
	if got := problemsOf(t, err); !slices.Equal(got, want) {
		t.Errorf("problems\n got %q\nwant %q", got, want)
	}
}

// TestValidateMissingField checks that a missing required field is reported
// at the pointer of the field, at the top and in nested objects.
func TestValidateMissingField(t *testing.T) {
	checkProblems(t, allTestKinds, `{"kind": "test.note"}`,
		Problem{"/title", `required field "title" is missing`})
	checkProblems(t, allTestKinds, `{"kind": "test.list", "entries": [{"ref": "a", "text": "t"}, {"ref": "b"}]}`,
		Problem{"/entries/1/text", `required field "text" is missing`})
}

// TestValidateKindNotAllowed checks the problems of the kind member: each
// stops the check and names the allowed kinds.
func TestValidateKindNotAllowed(t *testing.T) {
	allowed := []string{"test.note", "test.list"}
	for _, c := range []struct {
		name, doc, message string
	}{
		{"not allowed", `{"kind": "test.reply", "replies": [{"to": "q", "text": "a"}]}`, `kind "test.reply" is not allowed here`},
		{"missing", `{"title": "t"}`, `required field "kind" is missing`},
		{"not a string", `{"kind": 7, "title": 1}`, "expected string, got number"},
		{"null", `{"kind": null}`, "expected string, got null"},
		{"unknown", `{"kind": "test.gone"}`, `kind "test.gone" is not allowed here`},
	} {
		t.Run(c.name, func(t *testing.T) {
			checkProblems(t, allowed, c.doc, Problem{"/kind", c.message + "; allowed: test.list, test.note"})
		})
	}
	t.Run("allowed but unknown to the program", func(t *testing.T) {
		checkProblems(t, []string{"test.gone"}, `{"kind": "test.gone"}`,
			Problem{"/kind", `kind "test.gone" is unknown to this program; allowed: test.gone`})
	})
	t.Run("no kind allowed", func(t *testing.T) {
		_, err := testCatalog.check(nil, []byte(`{"kind": "test.note", "title": "t"}`))
		if ie := (*InvalidError)(nil); err == nil || errors.As(err, &ie) {
			t.Errorf("error %v, want a defect error", err)
		}
	})
}

// TestRepliesParsed checks that a valid result returns its kind, its typed
// value and its replies, and that malformed replies are problems.
func TestRepliesParsed(t *testing.T) {
	got, err := testCatalog.check(allTestKinds, []byte(`{"kind": "test.reply", "replies": [{"to": "q1", "text": "a"}, {"to": "q2", "text": "b"}]}`))
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	want := []Reply{{To: "q1", Text: "a"}, {To: "q2", Text: "b"}}
	if v, ok := got.Value.(*testReply); !ok || got.Kind != "test.reply" || !slices.Equal(got.Replies, want) || !slices.Equal(v.Replies, want) {
		t.Errorf("checked %+v", got)
	}

	note, err := testCatalog.check(allTestKinds, []byte(`{"kind": "test.note", "title": "t", "count": 3, "tags": ["x"]}`))
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	if v, ok := note.Value.(*testNote); !ok || v.Title != "t" || v.Count != 3 || note.Replies != nil {
		t.Errorf("checked %+v", note)
	}

	for _, c := range []struct {
		name, doc string
		want      Problem
	}{
		{"replies missing", `{"kind": "test.reply"}`, Problem{"/replies", `required field "replies" is missing`}},
		{"replies empty", `{"kind": "test.reply", "replies": []}`, Problem{"/replies", "must have at least one element"}},
		{"replies not a list", `{"kind": "test.note", "title": "t", "replies": "a"}`, Problem{"/replies", "expected array, got string"}},
		{"a reply without text", `{"kind": "test.note", "title": "t", "replies": [{"to": "q"}]}`, Problem{"/replies/0/text", `required field "text" is missing`}},
		{"a reply with empty to", `{"kind": "test.note", "title": "t", "replies": [{"to": "", "text": "a"}]}`, Problem{"/replies/0/to", "must not be empty"}},
		{"a reply with another member", `{"kind": "test.note", "title": "t", "replies": [{"to": "q", "text": "a", "cc": "x"}]}`, Problem{"/replies/0/cc", `unknown field "cc"`}},
	} {
		t.Run(c.name, func(t *testing.T) {
			checkProblems(t, allTestKinds, c.doc, c.want)
		})
	}
}

// TestValidateReportsEveryProblem checks that every problem of a result is
// reported, ordered by path, and how the reasons read.
func TestValidateReportsEveryProblem(t *testing.T) {
	doc := `{"kind": "test.note", "tags": ["a", ""], "count": "many", "colour": "red", "replies": [{"to": "q"}]}`
	_, err := testCatalog.check(allTestKinds, []byte(doc))
	want := []Problem{
		{"/colour", `unknown field "colour"`},
		{"/count", "expected integer, got string"},
		{"/replies/0/text", `required field "text" is missing`},
		{"/tags/1", "must not be empty"},
		{"/title", `required field "title" is missing`},
	}
	if got := problemsOf(t, err); !slices.Equal(got, want) {
		t.Errorf("problems\n got %q\nwant %q", got, want)
	}
	var ie *InvalidError
	errors.As(err, &ie)
	reasons := []string{
		`/colour: unknown field "colour"`,
		"/count: expected integer, got string",
		`/replies/0/text: required field "text" is missing`,
		"/tags/1: must not be empty",
		`/title: required field "title" is missing`,
	}
	if got := ie.Reasons(); !slices.Equal(got, reasons) {
		t.Errorf("reasons\n got %q\nwant %q", got, reasons)
	}
	if got := err.Error(); got != "invalid result: "+strings.Join(reasons, "; ") {
		t.Errorf("message %q", got)
	}
}

// TestValidateWrongType checks the problem for a value of the wrong JSON
// type; no other problem is reported at its location.
func TestValidateWrongType(t *testing.T) {
	for _, c := range []struct {
		name, doc string
		want      Problem
	}{
		{"number for string", `{"kind": "test.note", "title": 1}`, Problem{"/title", "expected string, got number"}},
		{"null for string", `{"kind": "test.note", "title": null}`, Problem{"/title", "expected string, got null"}},
		{"string for integer", `{"kind": "test.note", "title": "t", "count": "1"}`, Problem{"/count", "expected integer, got string"}},
		{"fraction for integer", `{"kind": "test.note", "title": "t", "count": 1.5}`, Problem{"/count", "expected integer, got number"}},
		{"boolean for integer", `{"kind": "test.note", "title": "t", "count": true}`, Problem{"/count", "expected integer, got boolean"}},
		{"object for array", `{"kind": "test.note", "title": "t", "tags": {}}`, Problem{"/tags", "expected array, got object"}},
		{"string for object", `{"kind": "test.list", "entries": ["a"]}`, Problem{"/entries/0", "expected object, got string"}},
		{"array for string element", `{"kind": "test.note", "title": "t", "tags": [[]]}`, Problem{"/tags/0", "expected string, got array"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			checkProblems(t, allTestKinds, c.doc, c.want)
		})
	}
}

// TestValidateUnknownField checks that a member outside the schema is
// reported at its own pointer, escaped, at any depth.
func TestValidateUnknownField(t *testing.T) {
	checkProblems(t, allTestKinds, `{"kind": "test.note", "title": "t", "colour": "red"}`,
		Problem{"/colour", `unknown field "colour"`})
	checkProblems(t, allTestKinds, `{"kind": "test.list", "entries": [{"ref": "a", "text": "t", "colour": "red"}]}`,
		Problem{"/entries/0/colour", `unknown field "colour"`})
	checkProblems(t, allTestKinds, `{"kind": "test.note", "title": "t", "a/b~c": 1}`,
		Problem{"/a~1b~0c", `unknown field "a/b~c"`})

	_, err := testCatalog.check(allTestKinds, []byte(`{"kind": "test.note", "title": "t", "a\nb": 1}`))
	var ie *InvalidError
	if !errors.As(err, &ie) || !slices.Equal(ie.Reasons(), []string{`"/a\nb": unknown field "a\nb"`}) {
		t.Errorf("error %v, want one reason with the path quoted", err)
	}
}

// TestValidateNotJSON checks the problems of a file that is not one JSON
// object; each is a problem of the whole file.
func TestValidateNotJSON(t *testing.T) {
	for _, c := range []struct {
		name, doc, message string
	}{
		{"empty", ``, "the result file is empty"},
		{"only white space", " \n\t", "the result file is empty"},
		{"cut short", `{"kind": `, "the result file is not valid JSON: unexpected EOF"},
		{"a syntax error", `{"kind" "test.note"}`, "the result file is not valid JSON: invalid character '\"' after object key (at byte 9)"},
		{"two values", `{"kind": "test.note", "title": "t"} {}`, "data follows the JSON value"},
		{"trailing garbage", `{"kind": "test.note", "title": "t"} x`, "data follows the JSON value"},
		{"an array", `[{"kind": "test.note"}]`, "the result must be a JSON object, got array"},
		{"a string", `"test.note"`, "the result must be a JSON object, got string"},
		{"null", `null`, "the result must be a JSON object, got null"},
	} {
		t.Run(c.name, func(t *testing.T) {
			checkProblems(t, allTestKinds, c.doc, Problem{"", c.message})
		})
	}
}

// TestValidateTooLarge checks that a file over MaxResultBytes is refused
// before it is parsed, and that one of exactly that size is read.
func TestValidateTooLarge(t *testing.T) {
	doc := `{"kind": "test.note", "title": "t"}`
	padded := doc + strings.Repeat(" ", MaxResultBytes-len(doc))
	if _, err := testCatalog.check(allTestKinds, []byte(padded)); err != nil {
		t.Errorf("a file of MaxResultBytes: %v", err)
	}
	checkProblems(t, allTestKinds, padded+" ", Problem{"", "the result file is larger than 1048576 bytes"})
}

// TestValidateProblemLimit checks that at most 50 problems are reported,
// followed by the number of the others.
func TestValidateProblemLimit(t *testing.T) {
	var b bytes.Buffer
	b.WriteString(`{"kind": "test.note", "title": "t"`)
	for i := range 60 {
		fmt.Fprintf(&b, `, "x%02d": 1`, i)
	}
	b.WriteString("}")
	_, err := testCatalog.check(allTestKinds, b.Bytes())
	got := problemsOf(t, err)
	if len(got) != 51 || got[0] != (Problem{"/x00", `unknown field "x00"`}) || got[49].Path != "/x49" {
		t.Fatalf("problems %q", got)
	}
	if got[50] != (Problem{"", "10 more problems are not reported"}) {
		t.Errorf("last problem %q", got[50])
	}
}

// TestValidateDecodeProblem checks that a problem Decode finds after the
// schema passed is reported at the pointer of its *kinds.PointerError, with
// the test catalog and with registered kinds.
func TestValidateDecodeProblem(t *testing.T) {
	checkProblems(t, allTestKinds, `{"kind": "test.list", "entries": [{"ref": "a", "text": "t"}, {"ref": "b", "text": "t"}, {"ref": "a", "text": "t"}]}`,
		Problem{"/entries/2/ref", `malformed result: /entries/2/ref: ref "a" repeats /entries/0/ref`})

	unit := func(id string, version int) string {
		return fmt.Sprintf(`{"unit": %q, "version": %d, "conclusion": "start"}`, id, version)
	}
	a, b := "0b6a4d7e-1c2f-4e8a-9a55-2f1d3c4b5a60", "7c9e6679-7425-40de-944b-e07fc1f90ae7"
	doc := `{"kind": "dispatcher.plan_check", "units": [` + unit(a, 1) + `, ` + unit(b, 1) + `, ` + unit(a, 2) + `]}`
	_, err := Check([]string{"dispatcher.plan_check"}, []byte(doc))
	got := problemsOf(t, err)
	if len(got) != 1 || got[0].Path != "/units/2/unit" || !strings.Contains(got[0].Message, "repeats /units/0/unit") {
		t.Errorf("problems %q", got)
	}
}

// TestParseExpect checks the form of expect.json, both ways.
func TestParseExpect(t *testing.T) {
	e, err := ParseExpect([]byte(`{"kinds": ["engineer.submit", "engineer.wait"]}`))
	if err != nil || !slices.Equal(e.Kinds, []string{"engineer.submit", "engineer.wait"}) {
		t.Fatalf("ParseExpect = %+v, %v", e, err)
	}
	data, err := e.Marshal()
	if err != nil || string(data) != `{"kinds":["engineer.submit","engineer.wait"]}` {
		t.Errorf("Marshal = %s, %v", data, err)
	}
	if again, err := ParseExpect(data); err != nil || !slices.Equal(again.Kinds, e.Kinds) {
		t.Errorf("ParseExpect(Marshal) = %+v, %v", again, err)
	}
	if _, err := ParseExpect([]byte(`{"kinds": ["test.unregistered"]}`)); err != nil {
		t.Errorf("an unregistered kind refused: %v", err)
	}

	for _, c := range []struct {
		name, doc, want string
	}{
		{"not JSON", `{"kinds": [`, "not one JSON value"},
		{"trailing data", `{"kinds": ["a"]} {}`, "not one JSON value"},
		{"not an object", `["a"]`, "not a JSON object"},
		{"an unknown member", `{"kinds": ["a"], "extra": 1}`, `unknown member "extra"`},
		{"a member in another case", `{"Kinds": ["a"]}`, `unknown member "Kinds"`},
		{"no kinds", `{}`, "kinds is missing or not an array"},
		{"null kinds", `{"kinds": null}`, "kinds is missing or not an array"},
		{"kinds not a list", `{"kinds": "a"}`, "kinds is missing or not an array"},
		{"empty kinds", `{"kinds": []}`, "lists no kind"},
		{"a kind that is not a string", `{"kinds": ["a", 1]}`, "kinds/1 is not a string"},
		{"an empty kind", `{"kinds": ["a", ""]}`, "kinds/1 is empty"},
		{"a kind listed twice", `{"kinds": ["a", "b", "a"]}`, `kind "a" is listed twice`},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := ParseExpect([]byte(c.doc))
			if err == nil || !strings.Contains(err.Error(), c.want) || !strings.HasPrefix(err.Error(), ExpectFile) {
				t.Errorf("error %v, want one naming %q", err, c.want)
			}
		})
	}

	for _, e := range []Expect{{}, {Kinds: []string{""}}, {Kinds: []string{"a", "a"}}} {
		if data, err := e.Marshal(); err == nil {
			t.Errorf("Marshal(%+v) = %s, want an error", e, data)
		}
	}
}

// TestKindFixturesPass checks that every published sample of a registered
// kind is a valid result of its kind.
func TestKindFixturesPass(t *testing.T) {
	samples := kindstest.All()
	if len(samples) == 0 {
		t.Fatal("no sample is published")
	}
	for _, s := range samples {
		t.Run(s.File, func(t *testing.T) {
			got, err := Check([]string{string(s.Kind)}, s.Data)
			if err != nil {
				t.Fatalf("Check: %v", err)
			}
			if got.Kind != string(s.Kind) || got.Value.ResultKind() != s.Kind || !slices.Equal(got.Replies, got.Value.ResultReplies()) {
				t.Errorf("checked %+v", got)
			}
		})
	}
}
