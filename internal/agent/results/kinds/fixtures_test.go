package kinds_test

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/google/jsonschema-go/jsonschema"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/agent/results/kinds/kindstest"
)

// TestKindFixturesDecode checks that every registered kind has a sample and
// that every sample names a registered kind, validates against its schema,
// decodes, and encodes again to a document the schema accepts.
func TestKindFixturesDecode(t *testing.T) {
	samples := kindstest.All()
	byKind := map[kinds.Name][]kindstest.Sample{}
	for _, s := range samples {
		byKind[s.Kind] = append(byKind[s.Kind], s)
	}
	for _, spec := range kinds.All() {
		got := kindstest.Samples(spec.Name)
		if len(got) == 0 {
			t.Errorf("kind %s has no sample", spec.Name)
		}
		if !reflect.DeepEqual(got, byKind[spec.Name]) {
			t.Errorf("Samples(%s) differs from the samples of All with that kind", spec.Name)
		}
	}
	for _, s := range samples {
		t.Run(s.File, func(t *testing.T) {
			spec, ok := kinds.Lookup(s.Kind)
			if !ok {
				t.Fatalf("sample names kind %q, which is not registered", s.Kind)
			}
			validate := compile(t, spec.Schema)
			if err := validate(s.Data); err != nil {
				t.Fatalf("sample does not validate: %v", err)
			}
			res, err := kinds.Decode(s.Data)
			if err != nil {
				t.Fatalf("Decode: %v", err)
			}
			if res.ResultKind() != s.Kind {
				t.Errorf("decoded kind %s", res.ResultKind())
			}
			again, err := json.Marshal(res)
			if err != nil {
				t.Fatalf("marshal decoded sample: %v", err)
			}
			if err := validate(again); err != nil {
				t.Fatalf("encoded sample does not validate: %v\n%s", err, again)
			}
			if _, err := kinds.Decode(again); err != nil {
				t.Fatalf("encoded sample does not decode: %v\n%s", err, again)
			}
		})
	}
}

func compile(t *testing.T, schema json.RawMessage) func(doc []byte) error {
	t.Helper()
	var s jsonschema.Schema
	if err := json.Unmarshal(schema, &s); err != nil {
		t.Fatalf("unmarshal schema: %v", err)
	}
	resolved, err := s.Resolve(nil)
	if err != nil {
		t.Fatalf("resolve schema: %v", err)
	}
	return func(doc []byte) error {
		dec := json.NewDecoder(bytes.NewReader(doc))
		dec.UseNumber()
		var v any
		if err := dec.Decode(&v); err != nil {
			return err
		}
		return resolved.Validate(v)
	}
}
