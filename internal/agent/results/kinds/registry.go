package kinds

import (
	"cmp"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"

	"github.com/google/jsonschema-go/jsonschema"
)

const schemaDialect = "https://json-schema.org/draft/2020-12/schema"

// Spec describes a registered result kind.
type Spec struct {
	// Name is the kind's name.
	Name Name
	// Schema is the JSON Schema (draft 2020-12) of the kind's documents,
	// derived from the kind's Go type when the package initialises. Every call
	// of All and Lookup returns its own copy of the same bytes.
	Schema json.RawMessage
	// RepliesRequired reports whether a result of the kind must carry at least
	// one reply.
	RepliesRequired bool
	// New returns a pointer to a new zero value of the kind's Go type.
	New func() Result
}

func (s Spec) clone() Spec {
	s.Schema = slices.Clone(s.Schema)
	return s
}

// replies says whether a kind requires replies.
type replies bool

const (
	repliesOptional replies = false
	repliesRequired replies = true
)

type kindEntry struct {
	name      Name
	typ       reflect.Type
	newResult func() Result
	replies   replies
}

var (
	envelopeType = reflect.TypeFor[Envelope]()
	kindEntries  []kindEntry
	global       *registry
)

func entryFor[T any, P interface {
	*T
	Result
}](name Name, r replies) kindEntry {
	return kindEntry{
		name:      name,
		typ:       reflect.TypeFor[T](),
		newResult: func() Result { return P(new(T)) },
		replies:   r,
	}
}

// registerKind registers the kind type T under name. It is called from a
// package-level variable declaration in the file that defines T.
func registerKind[T any, P interface {
	*T
	Result
}](name Name, r replies) struct{} {
	kindEntries = append(kindEntries, entryFor[T, P](name, r))
	return struct{}{}
}

// Every registerKind call is a package-level variable initialiser, and all of
// those run before any init function.
func init() {
	r, err := newRegistry(kindEntries)
	if err != nil {
		panic("kinds: " + err.Error())
	}
	global = r
}

// All returns every registered kind, sorted by name. Names are unique. Safe
// for concurrent use.
func All() []Spec {
	specs := make([]Spec, len(global.kinds))
	for i, k := range global.kinds {
		specs[i] = k.spec.clone()
	}
	return specs
}

// Lookup returns the kind named n and whether it is registered. Safe for
// concurrent use.
func Lookup(n Name) (Spec, bool) {
	k, ok := global.lookup(n)
	if !ok {
		return Spec{}, false
	}
	return k.spec.clone(), true
}

type registeredKind struct {
	spec Spec
	typ  reflect.Type
}

type registry struct {
	kinds  []registeredKind
	byName map[Name]int
}

func newRegistry(entries []kindEntry) (*registry, error) {
	r := &registry{byName: make(map[Name]int, len(entries))}
	for _, e := range entries {
		if !nameRE.MatchString(string(e.name)) {
			return nil, fmt.Errorf("kind name %q is not written <session>.<conclusion>", e.name)
		}
		if got := e.newResult().ResultKind(); got != e.name {
			return nil, fmt.Errorf("kind %s: its Go type %v reports kind %s", e.name, e.typ, got)
		}
		schema, err := kindSchema(e)
		if err != nil {
			return nil, fmt.Errorf("kind %s: %w", e.name, err)
		}
		r.kinds = append(r.kinds, registeredKind{
			spec: Spec{Name: e.name, Schema: schema, RepliesRequired: bool(e.replies), New: e.newResult},
			typ:  e.typ,
		})
	}
	slices.SortFunc(r.kinds, func(a, b registeredKind) int { return cmp.Compare(a.spec.Name, b.spec.Name) })
	for i, k := range r.kinds {
		if _, dup := r.byName[k.spec.Name]; dup {
			return nil, fmt.Errorf("kind %s is registered twice", k.spec.Name)
		}
		r.byName[k.spec.Name] = i
	}
	return r, nil
}

func (r *registry) lookup(n Name) (registeredKind, bool) {
	i, ok := r.byName[n]
	if !ok {
		return registeredKind{}, false
	}
	return r.kinds[i], true
}

func kindSchema(e kindEntry) ([]byte, error) {
	if err := checkEnvelope(e.typ); err != nil {
		return nil, err
	}
	s, err := schemaOf(e.typ)
	if err != nil {
		return nil, err
	}
	s.Schema = schemaDialect
	name := any(string(e.name))
	s.Properties["kind"] = &jsonschema.Schema{Type: "string", Const: &name}
	if e.replies {
		s.Required = append(s.Required, "replies")
		s.Properties["replies"].MinItems = jsonschema.Ptr(1)
	}
	if _, err = s.Resolve(nil); err != nil {
		return nil, fmt.Errorf("derived schema does not resolve: %w", err)
	}
	return json.Marshal(s)
}

// checkEnvelope requires struct type t to embed Envelope and to take the kind
// and replies members from it.
func checkEnvelope(t reflect.Type) error {
	if t.Kind() != reflect.Struct {
		return fmt.Errorf("%v is not a struct", t)
	}
	f, ok := t.FieldByName("Envelope")
	if !ok || !f.Anonymous || f.Type != envelopeType || len(f.Index) != 1 {
		return fmt.Errorf("%v does not embed Envelope", t)
	}
	for _, m := range jsonFields(t) {
		if (m.name == "kind" || m.name == "replies") && (len(m.index) != 2 || m.index[0] != f.Index[0]) {
			return fmt.Errorf("%v declares member %q, which belongs to Envelope", t, m.name)
		}
	}
	return nil
}
