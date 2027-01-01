package results

import (
	"encoding/json"
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/google/jsonschema-go/jsonschema"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/agent/results/kinds/kindstest"
)

// resolveWithJSONSchemaGo resolves schema with jsonschema-go, the library the
// evaluator is checked against.
func resolveWithJSONSchemaGo(t *testing.T, schema []byte) *jsonschema.Resolved {
	t.Helper()
	var s jsonschema.Schema
	if err := json.Unmarshal(schema, &s); err != nil {
		t.Fatalf("jsonschema-go cannot read the schema: %v\n%s", err, schema)
	}
	resolved, err := s.Resolve(nil)
	if err != nil {
		t.Fatalf("jsonschema-go cannot resolve the schema: %v\n%s", err, schema)
	}
	return resolved
}

// evaluateDoc evaluates doc against schema, checks that jsonschema-go judges
// its validity the same way and returns the problems as Check reports them.
func evaluateDoc(t *testing.T, schema, doc string) []Problem {
	t.Helper()
	n, err := compileSchema([]byte(schema))
	if err != nil {
		t.Fatalf("compileSchema: %v", err)
	}
	v, err := decodeJSON([]byte(doc))
	if err != nil {
		t.Fatalf("test document: %v", err)
	}
	var ps []problem
	n.evaluate(v, "", &ps)
	if theirs := resolveWithJSONSchemaGo(t, []byte(schema)).Validate(v); (theirs == nil) != (len(ps) == 0) {
		t.Errorf("%s: jsonschema-go says %v, the evaluator found %q", doc, theirs, ps)
	}
	if len(ps) == 0 {
		return nil
	}
	return invalid(ps).Problems
}

type evaluateCase struct {
	name, schema, doc string
	want              []Problem
}

func runEvaluateCases(t *testing.T, cases []evaluateCase) {
	t.Helper()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := evaluateDoc(t, c.schema, c.doc); !slices.Equal(got, c.want) {
				t.Errorf("problems\n got %q\nwant %q", got, c.want)
			}
		})
	}
}

// TestSchemaKeywordsSupported checks that the evaluator compiles the schema
// of every registered kind and refuses a keyword it does not support.
func TestSchemaKeywordsSupported(t *testing.T) {
	for _, spec := range kinds.All() {
		if _, err := compileSchema(spec.Schema); err != nil {
			t.Errorf("kind %s: %v", spec.Name, err)
		}
	}
	for _, c := range []struct {
		name, schema, want string
	}{
		{"an unknown keyword", `{"maxLength": 3}`, "schema/maxLength: the keyword is not supported"},
		{"else", `{"if": {}, "then": {}, "else": {}}`, "schema/else: the keyword is not supported"},
		{"a nested unknown keyword", `{"properties": {"a": {"items": {"format": "uuid"}}}}`, "schema/properties/a/items/format: the keyword is not supported"},
		{"items as a list", `{"items": [{}]}`, "schema/items: not an object or a boolean"},
		{"an enum of numbers", `{"enum": [1]}`, "schema/enum: only strings, booleans and null"},
		{"a pattern Go cannot compile", `{"pattern": "(?<=a)b"}`, "schema/pattern: error parsing regexp"},
		{"a remote reference", `{"$ref": "other.json"}`, "only a reference #/$defs/<name>"},
		{"a missing definition", `{"$ref": "#/$defs/a"}`, `$defs has no entry "a"`},
		{"a recursive reference", `{"$defs": {"a": {"items": {"$ref": "#/$defs/a"}}}, "$ref": "#/$defs/a"}`, `the reference to "a" is recursive`},
		{"nested definitions", `{"properties": {"a": {"$defs": {}}}}`, "only the root may hold $defs"},
		{"an unknown type", `{"type": "float"}`, `"float" is not a JSON type`},
	} {
		t.Run(c.name, func(t *testing.T) {
			if _, err := compileSchema([]byte(c.schema)); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("error %v, want one containing %q", err, c.want)
			}
		})
	}
	t.Run("annotations", func(t *testing.T) {
		schema := `{"$schema": "https://json-schema.org/draft/2020-12/schema", "title": "t", "description": "d", "default": 1}`
		if _, err := compileSchema([]byte(schema)); err != nil {
			t.Errorf("compileSchema: %v", err)
		}
	})
}

// TestSchemaPatternsCompile compiles every pattern of every registered schema
// with Go's regexp, which the evaluator uses.
func TestSchemaPatternsCompile(t *testing.T) {
	patterns := 0
	var walk func(v any)
	walk = func(v any) {
		switch x := v.(type) {
		case map[string]any:
			for k, e := range x {
				if s, ok := e.(string); ok && k == "pattern" {
					patterns++
					if _, err := regexp.Compile(s); err != nil {
						t.Errorf("pattern %q: %v", s, err)
					}
				}
				walk(e)
			}
		case []any:
			for _, e := range x {
				walk(e)
			}
		}
	}
	for _, spec := range kinds.All() {
		v, err := decodeJSON(spec.Schema)
		if err != nil {
			t.Fatalf("kind %s: %v", spec.Name, err)
		}
		walk(v)
	}
	if patterns == 0 {
		t.Error("no registered schema has a pattern")
	}
}

// TestEvaluatorAgreesWithJSONSchemaGo checks, for every published sample and
// each of its single-value mutations, that the evaluator and jsonschema-go
// judge validity alike under the sample's kind schema.
func TestEvaluatorAgreesWithJSONSchemaGo(t *testing.T) {
	for _, s := range kindstest.All() {
		t.Run(s.File, func(t *testing.T) {
			spec, ok := kinds.Lookup(s.Kind)
			if !ok {
				t.Fatalf("kind %s is not registered", s.Kind)
			}
			n, err := compileSchema(spec.Schema)
			if err != nil {
				t.Fatalf("compileSchema: %v", err)
			}
			resolved := resolveWithJSONSchemaGo(t, spec.Schema)
			doc, err := decodeJSON(s.Data)
			if err != nil {
				t.Fatalf("sample: %v", err)
			}
			valid, invalid := 0, 0
			for _, m := range mutations(doc) {
				var ps []problem
				n.evaluate(m, "", &ps)
				theirs := resolved.Validate(m)
				if (theirs == nil) != (len(ps) == 0) {
					encoded, _ := json.Marshal(m)
					t.Errorf("jsonschema-go says %v, the evaluator found %q for\n%s", theirs, ps, encoded)
				}
				if len(ps) == 0 {
					valid++
				} else {
					invalid++
				}
			}
			if valid == 0 || invalid == 0 {
				t.Errorf("mutations: %d valid, %d invalid; want both", valid, invalid)
			}
		})
	}
}

// mutations returns the document itself and one copy of it per change of a
// single value: a value replaced by null, by a value of another type or by an
// edge value of its own type, a member removed, an unknown member added.
func mutations(doc any) []any {
	out := []any{doc}
	var walk func(path []any, v any)
	walk = func(path []any, v any) {
		for _, r := range replacements(v) {
			out = append(out, replaceAt(doc, path, func(any) any { return r }))
		}
		switch x := v.(type) {
		case map[string]any:
			out = append(out, replaceAt(doc, path, func(c any) any {
				c.(map[string]any)["zz_unknown"] = "x"
				return c
			}))
			for _, k := range slices.Sorted(maps.Keys(x)) {
				out = append(out, replaceAt(doc, path, func(c any) any {
					delete(c.(map[string]any), k)
					return c
				}))
				walk(append(slices.Clone(path), k), x[k])
			}
		case []any:
			for i, e := range x {
				walk(append(slices.Clone(path), i), e)
			}
		}
	}
	walk(nil, doc)
	return out
}

func replacements(v any) []any {
	switch v.(type) {
	case string:
		return []any{nil, "", "x", json.Number("1")}
	case json.Number:
		return []any{nil, json.Number("0"), json.Number("1.5"), json.Number("2.0"), json.Number("9007199254740992"), "1"}
	case bool:
		return []any{nil, "true"}
	case []any:
		return []any{nil, []any{}, map[string]any{}}
	case map[string]any:
		return []any{nil, []any{}}
	}
	return nil
}

// replaceAt returns a deep copy of doc in which the value at path is replaced
// by what change returns for a copy of it.
func replaceAt(doc any, path []any, change func(any) any) any {
	copied := deepCopy(doc)
	if len(path) == 0 {
		return change(copied)
	}
	parent := copied
	for _, token := range path[:len(path)-1] {
		parent = child(parent, token)
	}
	switch p := parent.(type) {
	case map[string]any:
		k := path[len(path)-1].(string)
		p[k] = change(p[k])
	case []any:
		i := path[len(path)-1].(int)
		p[i] = change(p[i])
	}
	return copied
}

func child(v, token any) any {
	if m, ok := v.(map[string]any); ok {
		return m[token.(string)]
	}
	return v.([]any)[token.(int)]
}

func deepCopy(v any) any {
	switch x := v.(type) {
	case map[string]any:
		c := make(map[string]any, len(x))
		for k, e := range x {
			c[k] = deepCopy(e)
		}
		return c
	case []any:
		c := make([]any, len(x))
		for i, e := range x {
			c[i] = deepCopy(e)
		}
		return c
	}
	return v
}

// The schemas below have the shapes of the rules of kinds: exactly one of,
// at most one of, required when.
const (
	exactlyOneSchema = `{"type": "object", "additionalProperties": false,
		"properties": {"unit": {"type": "string", "minLength": 1}, "unit_ref": {"type": "string", "minLength": 1}, "path": {"type": "string"}},
		"required": ["path"],
		"allOf": [{"oneOf": [{"required": ["unit"]}, {"required": ["unit_ref"]}]}]}`
	atMostOneSchema = `{"type": "object",
		"properties": {"a": {"type": "string"}, "b": {"type": "string"}, "c": {"type": "string"}},
		"allOf": [{"not": {"anyOf": [{"required": ["a", "b"]}, {"required": ["a", "c"]}, {"required": ["b", "c"]}]}}]}`
	requiredWhenSchema = `{"type": "object",
		"properties": {"outcome": {"type": "string", "enum": ["dispose", "other", "explain"]}, "issues": {"type": "array", "minItems": 1}, "reason": {"type": "string", "minLength": 1}},
		"required": ["outcome"],
		"allOf": [
			{"if": {"properties": {"outcome": {"enum": ["dispose"]}}, "required": ["outcome"]}, "then": {"required": ["issues"]}},
			{"if": {"properties": {"outcome": {"enum": ["dispose", "explain"]}}, "required": ["outcome"]}, "then": {"required": ["reason"]}}]}`
)

// TestValidateComposites checks how the problems of allOf, oneOf, anyOf, not
// and if/then are reported.
func TestValidateComposites(t *testing.T) {
	plans := `{"type": "object", "properties": {"plans": {"type": "array", "items": ` + exactlyOneSchema + `}}}`
	runEvaluateCases(t, []evaluateCase{
		{"exactly one of, one present", exactlyOneSchema, `{"path": "p", "unit": "u"}`, nil},
		{
			"exactly one of, none present", exactlyOneSchema, `{"path": "p"}`,
			[]Problem{{"", `exactly one of "unit", "unit_ref" is present; none is`}},
		},
		{
			"exactly one of, both present", exactlyOneSchema, `{"path": "p", "unit": "u", "unit_ref": "r"}`,
			[]Problem{{"", `exactly one of "unit", "unit_ref" is present; "unit" and "unit_ref" are`}},
		},
		{
			"exactly one of, nested, with other problems", plans, `{"plans": [{"path": "p", "unit": "u"}, {"unit": "", "unit_ref": "r", "x": 1}]}`,
			[]Problem{
				{"/plans/1", `exactly one of "unit", "unit_ref" is present; "unit" and "unit_ref" are`},
				{"/plans/1/path", `required field "path" is missing`},
				{"/plans/1/unit", "must not be empty"},
				{"/plans/1/x", `unknown field "x"`},
			},
		},
		{
			"exactly one of alternatives that are not member sets", `{"oneOf": [{"type": "number"}, {"type": "integer"}]}`, `1`,
			[]Problem{{"", "must match exactly one of 2 alternatives; matches 2"}},
		},
		{
			"exactly one of alternatives, none matched", `{"oneOf": [{"type": "string"}, {"required": ["a"]}]}`, `{}`,
			[]Problem{{"", "must match exactly one of 2 alternatives; matches 0"}},
		},
		{"at most one of, one present", atMostOneSchema, `{"b": "x"}`, nil},
		{
			"at most one of, two present", atMostOneSchema, `{"a": "x", "c": "y"}`,
			[]Problem{{"", `at most one of "a", "b", "c" is present; "a" and "c" are`}},
		},
		{
			"at most one of, three present", atMostOneSchema, `{"a": "x", "b": "y", "c": "z"}`,
			[]Problem{{"", `at most one of "a", "b", "c" is present; "a", "b" and "c" are`}},
		},
		{
			"not of another schema", `{"not": {"type": "string"}}`, `"x"`,
			[]Problem{{"", "matches a schema it must not match"}},
		},
		{
			"any of, none matched", `{"anyOf": [{"type": "string"}, {"type": "boolean"}]}`, `1`,
			[]Problem{{"", "must match at least one of 2 alternatives; matches none"}},
		},
		{"required when, condition met", requiredWhenSchema, `{"outcome": "other"}`, nil},
		{
			"required when, member missing", requiredWhenSchema, `{"outcome": "dispose", "reason": "r"}`,
			[]Problem{{"/issues", `required field "issues" is missing`}},
		},
		{
			"required when, two rules", requiredWhenSchema, `{"outcome": "dispose"}`,
			[]Problem{{"/issues", `required field "issues" is missing`}, {"/reason", `required field "reason" is missing`}},
		},
		{
			"required when, member present but empty", requiredWhenSchema, `{"outcome": "dispose", "issues": [], "reason": "r"}`,
			[]Problem{{"/issues", "must have at least one element"}},
		},
		{
			"required when, condition member of the wrong value", requiredWhenSchema, `{"outcome": "none"}`,
			[]Problem{{"/outcome", `must be one of "dispose", "other", "explain"`}},
		},
		{
			"all of, union of the branches", `{"allOf": [{"required": ["a"]}, {"required": ["b"]}, {"properties": {"c": {"type": "string"}}}]}`, `{"c": 1}`,
			[]Problem{{"/a", `required field "a" is missing`}, {"/b", `required field "b" is missing`}, {"/c", "expected string, got number"}},
		},
		{
			"one problem for a repeated requirement", `{"allOf": [{"required": ["a"]}, {"required": ["a"]}]}`, `{}`,
			[]Problem{{"/a", `required field "a" is missing`}},
		},
	})
}

// TestValidateKeywords checks the problem of each other keyword and the order
// of problems: by path, array indexes by value, then by keyword.
func TestValidateKeywords(t *testing.T) {
	runEvaluateCases(t, []evaluateCase{
		{"enum", `{"enum": ["plan", "start"]}`, `"board"`, []Problem{{"", `must be one of "plan", "start"`}}},
		{"const", `{"const": "engineer.submit"}`, `"engineer.wait"`, []Problem{{"", `must be "engineer.submit"`}}},
		{"const null", `{"const": null}`, `false`, []Problem{{"", "must be null"}}},
		{"minLength 1", `{"minLength": 1}`, `""`, []Problem{{"", "must not be empty"}}},
		{"minLength counts characters", `{"minLength": 3}`, `"éé"`, []Problem{{"", "must be at least 3 characters long"}}},
		{"minLength met by characters", `{"minLength": 2}`, `"éé"`, nil},
		{"pattern", `{"pattern": "^[a-f0-9]{40}$"}`, `"abc"`, []Problem{{"", "must match the pattern ^[a-f0-9]{40}$"}}},
		{"pattern searches", `{"pattern": "b"}`, `"abc"`, nil},
		{"minimum", `{"type": "integer", "minimum": 1}`, `0`, []Problem{{"", "must be at least 1"}}},
		{"maximum", `{"type": "integer", "maximum": 9007199254740991}`, `9007199254740992`, []Problem{{"", "must be at most 9007199254740991"}}},
		{"maximum met", `{"type": "integer", "maximum": 9007199254740991}`, `9007199254740991`, nil},
		{"minimum of a negative bound", `{"type": "integer", "minimum": -9007199254740991}`, `-9007199254740992`, []Problem{{"", "must be at least -9007199254740991"}}},
		{"an integer with a zero fraction", `{"type": "integer"}`, `2.0`, nil},
		{"an integer with an exponent", `{"type": "integer"}`, `20e-1`, nil},
		{"an integer with a positive exponent", `{"type": "integer"}`, `0.002E+3`, nil},
		{"negative zero", `{"type": "integer"}`, `-0.0`, nil},
		{"a fraction", `{"type": "integer"}`, `10e-2`, []Problem{{"", "expected integer, got number"}}},
		{"a fraction with a huge negative exponent", `{"type": "integer"}`, `1e-400`, []Problem{{"", "expected integer, got number"}}},
		{"a number", `{"type": "number"}`, `1.5`, nil},
		{"a list of types", `{"type": ["string", "null"]}`, `1`, []Problem{{"", "expected string or null, got number"}}},
		{"minItems 1", `{"minItems": 1}`, `[]`, []Problem{{"", "must have at least one element"}}},
		{"minItems 2", `{"minItems": 2}`, `[1]`, []Problem{{"", "must have at least 2 elements"}}},
		{
			"items", `{"items": {"type": "string"}}`, `["a", 1, "b", true]`,
			[]Problem{{"/1", "expected string, got number"}, {"/3", "expected string, got boolean"}},
		},
		{
			"additionalProperties as a schema", `{"properties": {"a": {}}, "additionalProperties": {"type": "string"}}`, `{"a": 1, "b": 2}`,
			[]Problem{{"/b", "expected string, got number"}},
		},
		{"the false schema", `{"properties": {"a": false}}`, `{"a": 1}`, []Problem{{"/a", "no value is allowed here"}}},
		{
			"a reference", `{"$defs": {"id": {"type": "string", "minLength": 1}}, "properties": {"a": {"$ref": "#/$defs/id"}, "b": {"$ref": "#/$defs/id"}}}`, `{"a": "", "b": 2}`,
			[]Problem{{"/a", "must not be empty"}, {"/b", "expected string, got number"}},
		},
		{
			"a wrong type hides the other problems at its location", `{"type": "string", "minLength": 1, "enum": ["a"]}`, `[]`,
			[]Problem{{"", "expected string, got array"}},
		},
		{
			"several problems at one location, by keyword", `{"minLength": 1, "pattern": "^a$"}`, `""`,
			[]Problem{{"", "must not be empty"}, {"", "must match the pattern ^a$"}},
		},
		{
			"order of paths", `{"properties": {"a": {"items": {"type": "string"}}, "b": {"type": "string"}}, "required": ["c"]}`,
			`{"b": 1, "a": [1, "x", "x", "x", "x", "x", "x", "x", "x", "x", 2]}`,
			[]Problem{{"/a/0", "expected string, got number"}, {"/a/10", "expected string, got number"}, {"/b", "expected string, got number"}, {"/c", `required field "c" is missing`}},
		},
	})
}
