package kinds

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/google/jsonschema-go/jsonschema"

	"github.com/wangzw/deepflow/internal/base/ids"
)

type sampleMode string

func (sampleMode) Values() []string { return []string{"plain", "detailed"} }

type sampleChild struct {
	Label string `json:"label"`
	Note  string `json:"note,omitempty"`
}

// sampleRules is a kind type that uses every form and rule of the derivation.
type sampleRules struct {
	Envelope
	Title    string        `json:"title"`
	Tags     []string      `json:"tags"`
	Labels   []string      `json:"labels,omitempty"`
	Mode     sampleMode    `json:"mode"`
	Item     ids.ItemID    `json:"item"`
	Commit   Commit        `json:"commit"`
	At       time.Time     `json:"at"`
	Ref      Ref           `json:"ref"`
	Path     Path          `json:"path"`
	Count    int64         `json:"count"`
	Child    sampleChild   `json:"child"`
	Children []sampleChild `json:"children,omitempty"`
	Extra    *sampleChild  `json:"extra,omitempty"`
	Flag     bool          `json:"flag,omitempty"`
	Left     ids.ItemID    `json:"left,omitempty"`
	Right    string        `json:"right,omitempty"`
	First    string        `json:"first,omitempty"`
	Second   []string      `json:"second,omitempty"`
	Detail   string        `json:"detail,omitempty"`
	Notes    []string      `json:"notes,omitempty"`
}

func (*sampleRules) ResultKind() Name { return "sample.rules" }

var _ = declareRules[sampleRules](
	atLeastOne("labels"),
	positive("count"),
	exactlyOne("left", "right"),
	atMostOne("first", "second"),
	requiredWhen("mode", []string{"detailed"}, "detail", "notes"),
)

const (
	testUUID   = "0192f3a4-5b6c-7d8e-9f01-23456789abcd"
	testCommit = "3f786850e387550fdab836ed7e6dc881de23001b"
)

const sampleRulesDoc = `{
	"kind": "sample.rules",
	"title": "a title",
	"tags": [],
	"mode": "plain",
	"item": "` + testUUID + `",
	"commit": "` + testCommit + `",
	"at": "2027-01-01T08:00:00+08:00",
	"ref": "unit-1",
	"path": "docs/design/architecture.md",
	"count": 1,
	"child": {"label": "a child"},
	"left": "` + testUUID + `"
}`

// compileSchema resolves schema and returns a function that validates a
// document against it.
func compileSchema(t *testing.T, schema json.RawMessage) func(doc []byte) error {
	t.Helper()
	var s jsonschema.Schema
	if err := json.Unmarshal(schema, &s); err != nil {
		t.Fatalf("unmarshal schema: %v\n%s", err, schema)
	}
	resolved, err := s.Resolve(nil)
	if err != nil {
		t.Fatalf("resolve schema: %v\n%s", err, schema)
	}
	return func(doc []byte) error {
		dec := json.NewDecoder(bytes.NewReader(doc))
		dec.UseNumber()
		var v any
		if err := dec.Decode(&v); err != nil {
			t.Fatalf("test document is not JSON: %v\n%s", err, doc)
		}
		return resolved.Validate(v)
	}
}

// kindSpec registers the kind type T alone and returns its spec.
func kindSpec[T any, P interface {
	*T
	Result
}](t *testing.T, name Name, r replies) Spec {
	t.Helper()
	reg, err := newRegistry([]kindEntry{entryFor[T, P](name, r)})
	if err != nil {
		t.Fatalf("register %s: %v", name, err)
	}
	return reg.kinds[0].spec
}

// typeSchema derives the schema of T, which need not be a kind type.
func typeSchema[T any](t *testing.T) json.RawMessage {
	t.Helper()
	s, err := schemaOf(reflect.TypeFor[T]())
	if err != nil {
		t.Fatalf("derive schema: %v", err)
	}
	b, err := json.Marshal(s)
	if err != nil {
		t.Fatalf("marshal schema: %v", err)
	}
	return b
}

// edit changes a document decoded with UseNumber.
type edit func(doc map[string]any)

func set(member string, v any) edit { return func(d map[string]any) { d[member] = v } }

func del(member string) edit { return func(d map[string]any) { delete(d, member) } }

func in(member string, e edit) edit {
	return func(d map[string]any) { e(d[member].(map[string]any)) }
}

func edits(es ...edit) edit {
	return func(d map[string]any) {
		for _, e := range es {
			e(d)
		}
	}
}

// edited returns base with e applied.
func edited(t *testing.T, base string, e edit) []byte {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(base))
	dec.UseNumber()
	var doc map[string]any
	if err := dec.Decode(&doc); err != nil {
		t.Fatalf("base document is not JSON: %v", err)
	}
	e(doc)
	b, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal edited document: %v", err)
	}
	return b
}

type schemaCase struct {
	name  string
	edit  edit
	valid bool
}

// checkSchemaCases validates base with each case's edit applied and compares
// the outcome with the case's validity.
func checkSchemaCases(t *testing.T, schema json.RawMessage, base string, cases []schemaCase) {
	t.Helper()
	validate := compileSchema(t, schema)
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			doc := edited(t, base, c.edit)
			err := validate(doc)
			switch {
			case c.valid && err != nil:
				t.Errorf("rejected: %v\n%s", err, doc)
			case !c.valid && err == nil:
				t.Errorf("accepted\n%s", doc)
			}
		})
	}
}

func obj(kv ...any) map[string]any {
	m := map[string]any{}
	for i := 0; i < len(kv); i += 2 {
		m[kv[i].(string)] = kv[i+1]
	}
	return m
}

func list(vs ...any) []any { return vs }

// TestSchemaRules checks that a derived schema enforces every rule of a
// result kind's form, and that the derivation refuses types and rules it
// cannot turn into such a schema.
func TestSchemaRules(t *testing.T) {
	spec := kindSpec[sampleRules](t, "sample.rules", repliesOptional)
	noop := func(map[string]any) {}
	checkSchemaCases(t, spec.Schema, sampleRulesDoc, []schemaCase{
		{"the base document", noop, true},
		{"an optional nested object", set("extra", obj("label", "x")), true},
		{"a list of nested objects", set("children", list(obj("label", "a", "note", "n"))), true},
		{"a reply", set("replies", list(obj("to", "q1", "text", "an answer"))), true},
		{"an optional boolean", set("flag", true), true},

		{"an unknown top-level member", set("colour", "red"), false},
		{"an unknown member of a nested object", in("child", set("colour", "red")), false},
		{"an unknown member of a list element", set("children", list(obj("label", "a", "colour", "red"))), false},
		{"an unknown member of an optional object", set("extra", obj("label", "a", "colour", "red")), false},
		{"an unknown member of a reply", set("replies", list(obj("to", "q", "text", "t", "colour", "red"))), false},

		{"a missing required member", del("title"), false},
		{"a missing required nested member", set("child", obj()), false},
		{"a missing required reply member", set("replies", list(obj("to", "q"))), false},
		{"an empty required string", set("title", ""), false},
		{"an empty required nested string", set("child", obj("label", "")), false},
		{"an empty required reply string", set("replies", list(obj("to", "", "text", "t"))), false},
		{"a missing required list", del("tags"), false},
		{"a null required list", set("tags", nil), false},
		{"a null list element", set("tags", list(nil)), false},
		{"a required list of text", set("tags", list("a", "b")), true},
		{"an empty element of a required list of text", set("tags", list("a", "")), false},
		{"a null optional object", set("extra", nil), false},
		{"a null optional list", set("children", nil), false},
		{"a boolean written as a string", set("flag", "yes"), false},

		{"a non-empty at-least-one list", set("labels", list("a")), true},
		{"an empty at-least-one list", set("labels", list()), false},

		{"a value outside the enum", set("mode", "verbose"), false},
		{"an empty enum value", set("mode", ""), false},

		{"an identifier in upper case", set("item", strings.ToUpper(testUUID)), false},
		{"an identifier without hyphens", set("item", strings.ReplaceAll(testUUID, "-", "")), false},
		{"an identifier with a hyphen out of place", set("item", "0192f3a45-b6c-7d8e-9f01-23456789abcd"), false},
		{"an empty identifier", set("item", ""), false},

		{"a 64-digit commit", set("commit", strings.Repeat("ab", 32)), true},
		{"a 39-digit commit", set("commit", testCommit[:39]), false},
		{"a 41-digit commit", set("commit", testCommit+"a"), false},
		{"an abbreviated commit", set("commit", testCommit[:7]), false},
		{"a commit in upper case", set("commit", strings.ToUpper(testCommit)), false},

		{"a time in UTC with a fraction", set("at", "2027-01-01T00:00:00.5Z"), true},
		{"a leap day", set("at", "2028-02-29T00:00:00Z"), true},
		{"February 29 of a common year", set("at", "2027-02-29T00:00:00Z"), false},
		{"a day the month does not have", set("at", "2027-04-31T00:00:00Z"), false},
		{"a time without a zone", set("at", "2027-01-01T00:00:00"), false},
		{"a date without a time", set("at", "2027-01-01"), false},
		{"a time with a space for T", set("at", "2027-01-01 00:00:00Z"), false},

		{"a 64-character ref", set("ref", "a"+strings.Repeat("b", 63)), true},
		{"a ref with dots, underscores and hyphens", set("ref", "U1.a_b-c"), true},
		{"a 65-character ref", set("ref", "a"+strings.Repeat("b", 64)), false},
		{"a ref starting with a hyphen", set("ref", "-unit"), false},
		{"a ref with a slash", set("ref", "unit/1"), false},
		{"a ref with a space", set("ref", "unit 1"), false},
		{"an empty ref", set("ref", ""), false},

		{"an absolute path", set("path", "/etc/passwd"), false},
		{"an empty path", set("path", ""), false},

		{"the largest safe integer", set("count", json.Number("9007199254740991")), true},
		{"an integer written with a zero fraction", set("count", json.Number("2.0")), true},
		{"a count of zero", set("count", json.Number("0")), false},
		{"a negative count", set("count", json.Number("-1")), false},
		{"a fractional count", set("count", json.Number("1.5")), false},
		{"a count beyond the safe range", set("count", json.Number("9007199254740992")), false},
		{"a count written as a string", set("count", "1"), false},

		{"the other member of an exactly-one pair", edits(del("left"), set("right", "why")), true},
		{"neither member of an exactly-one pair", del("left"), false},
		{"both members of an exactly-one pair", set("right", "why"), false},
		{"an empty member of an exactly-one pair", edits(del("left"), set("right", "")), false},

		{"one member of an at-most-one pair", set("first", "f"), true},
		{"the other member of an at-most-one pair", set("second", list("s")), true},
		{"both members of an at-most-one pair", edits(set("first", "f"), set("second", list("s"))), false},
		{"an empty list in an at-most-one pair", set("second", list()), false},

		{"members required by a value, present", edits(set("mode", "detailed"), set("detail", "d"), set("notes", list("n"))), true},
		{"a member required by a value, missing", edits(set("mode", "detailed"), set("notes", list("n"))), false},
		{"a list required by a value, empty", edits(set("mode", "detailed"), set("detail", "d"), set("notes", list())), false},
		{"a required-when member under another value", set("detail", "d"), true},

		{"another kind name", set("kind", "sample.other"), false},
		{"a missing kind", del("kind"), false},
	})

	t.Run("a type that is not a kind", func(t *testing.T) {
		checkSchemaCases(t, typeSchema[sampleChild](t), `{"label": "a child"}`, []schemaCase{
			{"the base document", noop, true},
			{"an optional member", set("note", "n"), true},
			{"a missing required member", del("label"), false},
			{"an unknown member", set("kind", "sample.rules"), false},
		})
	})

	t.Run("time form agrees with time.Time", func(t *testing.T) {
		re := regexp.MustCompile(timePattern)
		decodes := func(s string) bool {
			var tm time.Time
			return tm.UnmarshalJSON([]byte(`"`+s+`"`)) == nil
		}
		for _, year := range []string{"0000", "0004", "0100", "0400", "1900", "2000", "2024", "2027", "2100", "2400", "9999"} {
			for month := 0; month <= 13; month++ {
				for day := 0; day <= 32; day++ {
					s := fmt.Sprintf("%s-%02d-%02dT12:34:56Z", year, month, day)
					if re.MatchString(s) != decodes(s) {
						t.Errorf("%s: pattern matches %v, time.Time decodes %v", s, re.MatchString(s), decodes(s))
					}
				}
			}
		}
		for _, c := range []struct {
			s     string
			match bool
		}{
			{"2027-01-01T00:00:00Z", true},
			{"2027-01-01T23:59:59.123456789Z", true},
			{"2027-01-01T23:59:59.1234567891Z", true},
			{"2027-01-01T23:59:59+23:59", true},
			{"2027-01-01T23:59:59-00:00", true},
			{"2027-01-01T24:00:00Z", false},
			{"2027-01-01T23:60:00Z", false},
			{"2027-01-01T23:59:60Z", false},
			{"2027-01-01T23:59:59.Z", false},
			{"2027-01-01T23:59:59+24:00", false},
			{"2027-01-01T23:59:59+23:60", false},
			{"2027-01-01T23:59:59+0800", false},
			{"2027-01-01t23:59:59Z", false},
			{"2027-01-01T23:59:59z", false},
			{"2027-01-01T1:00:00Z", false},
			{"20270-01-01T00:00:00Z", false},
		} {
			if got := re.MatchString(c.s); got != c.match {
				t.Errorf("%s: pattern matches %v, want %v", c.s, got, c.match)
			}
			if c.match && !decodes(c.s) {
				t.Errorf("%s: pattern matches but time.Time does not decode it", c.s)
			}
		}
	})

	t.Run("derivation refuses", func(t *testing.T) {
		for _, c := range []struct {
			name string
			typ  reflect.Type
			want string
		}{
			{"a named text type without a form or values", reflect.TypeFor[badNamedTextHolder](), "without a form or Values"},
			{"a field without a JSON name", reflect.TypeFor[badUntaggedHolder](), "lower snake case JSON name"},
			{"a JSON name not in lower snake case", reflect.TypeFor[badCamelHolder](), "lower snake case JSON name"},
			{"a map member", reflect.TypeFor[badMapHolder](), "do not use Go kind"},
			{"a floating-point member", reflect.TypeFor[badFloatHolder](), "do not use Go kind"},
			{"values declared on the pointer", reflect.TypeFor[badPointerValuesHolder](), "on its pointer"},
			{"an empty value set", reflect.TypeFor[badEmptyValuesHolder](), "has no values"},
			{"a rule naming an unknown member", reflect.TypeFor[badUnknownRuleHolder](), `no member "b"`},
			{"a list rule on text", reflect.TypeFor[badListRuleHolder](), `not "array"`},
			{"a presence rule on a required member", reflect.TypeFor[badRequiredPairHolder](), "is required"},
			{"a required-when value outside the enum", reflect.TypeFor[badWhenHolder](), "is not a value"},
		} {
			t.Run(c.name, func(t *testing.T) {
				_, err := schemaOf(c.typ)
				if err == nil || !strings.Contains(err.Error(), c.want) {
					t.Errorf("error %v, want one containing %q", err, c.want)
				}
			})
		}
	})
}

type badNamedText string

type badNamedTextHolder struct {
	V badNamedText `json:"v"`
}

type badUntaggedHolder struct {
	V string
}

type badCamelHolder struct {
	V string `json:"someValue"`
}

type badMapHolder struct {
	M map[string]string `json:"m"`
}

type badFloatHolder struct {
	F float64 `json:"f"`
}

type badPointerValues string

func (*badPointerValues) Values() []string { return []string{"a"} }

type badPointerValuesHolder struct {
	V badPointerValues `json:"v"`
}

type badEmptyValues string

func (badEmptyValues) Values() []string { return nil }

type badEmptyValuesHolder struct {
	V badEmptyValues `json:"v"`
}

type badUnknownRuleHolder struct {
	A []string `json:"a"`
}

type badListRuleHolder struct {
	A string `json:"a"`
}

type badRequiredPairHolder struct {
	A string `json:"a"`
	B string `json:"b,omitempty"`
}

type badWhenHolder struct {
	M sampleMode `json:"m"`
	D string     `json:"d,omitempty"`
}

var (
	_ = declareRules[badUnknownRuleHolder](atLeastOne("b"))
	_ = declareRules[badListRuleHolder](atLeastOne("a"))
	_ = declareRules[badRequiredPairHolder](exactlyOne("a", "b"))
	_ = declareRules[badWhenHolder](requiredWhen("m", []string{"verbose"}, "d"))
)
