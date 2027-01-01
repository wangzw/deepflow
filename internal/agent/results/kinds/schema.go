package kinds

import (
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
)

// maxSafeInteger bounds every integer member, so that a number a schema
// accepts is exact in a float64 and fits the Go integer it decodes into.
const maxSafeInteger = 1<<53 - 1

var (
	timeType     = reflect.TypeFor[time.Time]()
	valueSetType = reflect.TypeFor[valueSet]()
	memberNameRE = regexp.MustCompile(`^[a-z][a-z0-9]*(_[a-z0-9]+)*$`)

	forms     = map[reflect.Type]string{}
	typeRules = map[reflect.Type][]rule{}
)

// valueSet is implemented by a string type whose values form a closed set. The
// schema of such a type is an enum of its values.
type valueSet interface {
	Values() []string
}

// rule adds keywords to the schema of the struct type it is declared for. It
// runs after the schemas of the type's members are complete.
type rule func(s *jsonschema.Schema) error

// declareForm makes the schema of T accept non-empty text that matches
// pattern. It is called from package-level variable declarations.
func declareForm[T any](pattern string) struct{} {
	forms[reflect.TypeFor[T]()] = pattern
	return struct{}{}
}

// declareRules adds rules to the schema of the struct type T. It is called
// from package-level variable declarations.
func declareRules[T any](rules ...rule) struct{} {
	t := reflect.TypeFor[T]()
	typeRules[t] = append(typeRules[t], rules...)
	return struct{}{}
}

// atLeastOne makes each named list member hold at least one element when it
// is present.
func atLeastOne(members ...string) rule {
	return func(s *jsonschema.Schema) error {
		for _, m := range members {
			p, err := memberSchema(s, m, "array")
			if err != nil {
				return fmt.Errorf("atLeastOne: %w", err)
			}
			p.MinItems = jsonschema.Ptr(1)
		}
		return nil
	}
}

// positive makes each named integer member at least 1.
func positive(members ...string) rule {
	return func(s *jsonschema.Schema) error {
		for _, m := range members {
			p, err := memberSchema(s, m, "integer")
			if err != nil {
				return fmt.Errorf("positive: %w", err)
			}
			p.Minimum = jsonschema.Ptr(1.0)
		}
		return nil
	}
}

// exactlyOne requires exactly one of the named optional members.
func exactlyOne(members ...string) rule {
	return func(s *jsonschema.Schema) error {
		if err := presenceMembers(s, members); err != nil {
			return fmt.Errorf("exactlyOne: %w", err)
		}
		alternatives := make([]*jsonschema.Schema, 0, len(members))
		for _, m := range members {
			alternatives = append(alternatives, &jsonschema.Schema{Required: []string{m}})
		}
		s.AllOf = append(s.AllOf, &jsonschema.Schema{OneOf: alternatives})
		return nil
	}
}

// atMostOne allows at most one of the named optional members.
func atMostOne(members ...string) rule {
	return func(s *jsonschema.Schema) error {
		if err := presenceMembers(s, members); err != nil {
			return fmt.Errorf("atMostOne: %w", err)
		}
		var pairs []*jsonschema.Schema
		for i, a := range members {
			for _, b := range members[i+1:] {
				pairs = append(pairs, &jsonschema.Schema{Required: []string{a, b}})
			}
		}
		s.AllOf = append(s.AllOf, &jsonschema.Schema{Not: &jsonschema.Schema{AnyOf: pairs}})
		return nil
	}
}

// requiredWhen requires the named optional members when the enum member holds
// one of values.
func requiredWhen(member string, values []string, required ...string) rule {
	return func(s *jsonschema.Schema) error {
		p, err := memberSchema(s, member, "string")
		if err != nil {
			return fmt.Errorf("requiredWhen: %w", err)
		}
		if p.Enum == nil {
			return fmt.Errorf("requiredWhen: member %q has no closed value set", member)
		}
		if len(values) == 0 || len(required) == 0 {
			return errors.New("requiredWhen: needs at least one value and one required member")
		}
		enum := make([]any, 0, len(values))
		for _, v := range values {
			if !slices.Contains(p.Enum, any(v)) {
				return fmt.Errorf("requiredWhen: %q is not a value of member %q", v, member)
			}
			enum = append(enum, v)
		}
		if err := presenceMembers(s, required); err != nil {
			return fmt.Errorf("requiredWhen: %w", err)
		}
		s.AllOf = append(s.AllOf, &jsonschema.Schema{
			If: &jsonschema.Schema{
				Properties: map[string]*jsonschema.Schema{member: {Enum: enum}},
				Required:   []string{member},
			},
			Then: &jsonschema.Schema{Required: slices.Clone(required)},
		})
		return nil
	}
}

// presenceMembers checks that the named members are optional and makes each
// of them non-empty when present, so that a member a rule counts as present is
// still there after the decoded value is encoded again with omitempty.
func presenceMembers(s *jsonschema.Schema, members []string) error {
	if len(members) == 0 {
		return errors.New("names no member")
	}
	for _, m := range members {
		p, err := memberSchema(s, m, "")
		if err != nil {
			return err
		}
		if slices.Contains(s.Required, m) {
			return fmt.Errorf("member %q is required, not optional", m)
		}
		nonEmptyText(p)
		if p.Type == "array" && p.MinItems == nil {
			p.MinItems = jsonschema.Ptr(1)
		}
	}
	return nil
}

func memberSchema(s *jsonschema.Schema, name, typ string) (*jsonschema.Schema, error) {
	p, ok := s.Properties[name]
	if !ok {
		return nil, fmt.Errorf("the type has no member %q", name)
	}
	if typ != "" && p.Type != typ {
		return nil, fmt.Errorf("member %q is %q, not %q", name, p.Type, typ)
	}
	return p, nil
}

func nonEmptyText(p *jsonschema.Schema) {
	if p.Type == "string" && p.MinLength == nil && p.Enum == nil {
		p.MinLength = jsonschema.Ptr(1)
	}
}

// schemaOf derives the schema of t: jsonschema.For's schema with no null
// anywhere, the forms, value sets and integer bounds of the members, non-empty
// required text and the rules declared for each struct type.
func schemaOf(t reflect.Type) (*jsonschema.Schema, error) {
	s, err := jsonschema.ForType(t, nil)
	if err != nil {
		return nil, err
	}
	if err := refine(t, s); err != nil {
		return nil, fmt.Errorf("schema of %v: %w", t, err)
	}
	return s, nil
}

func refine(t reflect.Type, s *jsonschema.Schema) error {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	dropNull(s)
	if pattern, ok := forms[t]; ok {
		if s.Type != "string" {
			return fmt.Errorf("%v has a text form but is %q", t, s.Type)
		}
		if _, err := regexp.Compile(pattern); err != nil {
			return fmt.Errorf("form of %v: %w", t, err)
		}
		s.MinLength = jsonschema.Ptr(1)
		s.Pattern = pattern
		return nil
	}
	if t.Implements(valueSetType) {
		return refineValueSet(t, s)
	}
	if reflect.PointerTo(t).Implements(valueSetType) {
		return fmt.Errorf("%v declares Values on its pointer; declare it on the value", t)
	}
	switch t.Kind() {
	case reflect.String:
		if t.PkgPath() != "" {
			return fmt.Errorf("%v is a named text type without a form or Values", t)
		}
	case reflect.Bool, reflect.Int8, reflect.Int16, reflect.Int32:
	case reflect.Int, reflect.Int64:
		s.Minimum = jsonschema.Ptr(float64(-maxSafeInteger))
		s.Maximum = jsonschema.Ptr(float64(maxSafeInteger))
	case reflect.Slice:
		return refine(t.Elem(), s.Items)
	case reflect.Struct:
		return refineStruct(t, s)
	default:
		return fmt.Errorf("%v: result documents do not use Go kind %v", t, t.Kind())
	}
	return nil
}

func refineValueSet(t reflect.Type, s *jsonschema.Schema) error {
	if t.Kind() != reflect.String {
		return fmt.Errorf("%v declares Values but is not a string type", t)
	}
	vs, ok := reflect.Zero(t).Interface().(valueSet)
	if !ok {
		return fmt.Errorf("%v does not implement Values", t)
	}
	values := vs.Values()
	if len(values) == 0 {
		return fmt.Errorf("%v has no values", t)
	}
	s.Enum = make([]any, 0, len(values))
	for i, v := range values {
		if v == "" || slices.Contains(values[:i], v) {
			return fmt.Errorf("%v: value %q is empty or repeated", t, v)
		}
		s.Enum = append(s.Enum, v)
	}
	return nil
}

func refineStruct(t reflect.Type, s *jsonschema.Schema) error {
	if err := checkFields(t); err != nil {
		return err
	}
	fields := jsonFields(t)
	if len(fields) != len(s.Properties) {
		return fmt.Errorf("%v has %d members but its derived schema has %d", t, len(fields), len(s.Properties))
	}
	for _, f := range fields {
		p, ok := s.Properties[f.name]
		if !ok {
			return fmt.Errorf("%v: derived schema lacks member %q", t, f.name)
		}
		if err := refine(f.typ, p); err != nil {
			return fmt.Errorf("%s: %w", f.name, err)
		}
		if !f.optional {
			nonEmptyText(p)
			if p.Type == "array" && p.Items != nil {
				nonEmptyText(p.Items)
			}
		}
	}
	for _, r := range typeRules[t] {
		if err := r(s); err != nil {
			return fmt.Errorf("rule of %v: %w", t, err)
		}
	}
	return nil
}

func dropNull(s *jsonschema.Schema) {
	if s.Types == nil {
		return
	}
	types := slices.DeleteFunc(slices.Clone(s.Types), func(t string) bool { return t == "null" })
	if len(types) == 1 {
		s.Type, s.Types = types[0], nil
		return
	}
	s.Types = types
}

// checkFields requires every embedded field to be an untagged struct and every
// other exported field to carry a lower snake case JSON name.
func checkFields(t reflect.Type) error {
	for _, f := range reflect.VisibleFields(t) {
		if f.Anonymous {
			if _, tagged := f.Tag.Lookup("json"); tagged || f.Type.Kind() != reflect.Struct {
				return fmt.Errorf("%v: embedded field %s must be an untagged struct", t, f.Name)
			}
			continue
		}
		if !f.IsExported() {
			continue
		}
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if !memberNameRE.MatchString(name) {
			return fmt.Errorf("%v: field %s needs a lower snake case JSON name, has %q", t, f.Name, name)
		}
	}
	return nil
}

type jsonField struct {
	name     string
	typ      reflect.Type
	optional bool
	index    []int
}

// jsonFields lists the members of struct type t as encoding/json reads them,
// with the fields of embedded structs promoted.
func jsonFields(t reflect.Type) []jsonField {
	var fields []jsonField
	for _, f := range reflect.VisibleFields(t) {
		if f.Anonymous || !f.IsExported() {
			continue
		}
		name, opts, _ := strings.Cut(f.Tag.Get("json"), ",")
		optional := slices.ContainsFunc(strings.Split(opts, ","), func(o string) bool {
			return o == "omitempty" || o == "omitzero"
		})
		fields = append(fields, jsonField{name: name, typ: f.Type, optional: optional, index: f.Index})
	}
	return fields
}
