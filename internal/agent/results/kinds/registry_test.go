package kinds

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

const assistantDoc = `{"kind": "assistant.reply", "replies": [{"to": "q1", "text": "an answer"}]}`

type sampleEntry struct {
	Ref Ref `json:"ref"`
}

// sampleDuplicates is a kind type with a duplicate rule on its entries.
type sampleDuplicates struct {
	Envelope
	Entries []sampleEntry `json:"entries"`
}

func (*sampleDuplicates) ResultKind() Name { return "sample.duplicates" }

func (d *sampleDuplicates) checkDuplicates() error {
	refs := newUniqueValues("ref")
	for i, e := range d.Entries {
		if err := refs.add(string(e.Ref), pointer("", "entries", i, "ref")); err != nil {
			return err
		}
	}
	return nil
}

type noEnvelope struct {
	Kind Name `json:"kind"`
}

func (*noEnvelope) ResultKind() Name       { return "sample.no_envelope" }
func (*noEnvelope) ResultReplies() []Reply { return nil }

type ownKindMember struct {
	Envelope
	Kind Name `json:"kind"`
}

func (*ownKindMember) ResultKind() Name { return "sample.own_kind" }

// TestRegistry checks that every registered kind has a well-formed spec and
// that the registry refuses inconsistent registrations.
func TestRegistry(t *testing.T) {
	specs := All()
	if len(specs) == 0 {
		t.Fatal("no kind is registered")
	}
	for i, spec := range specs {
		if i > 0 && specs[i-1].Name >= spec.Name {
			t.Errorf("All is not sorted by unique name: %s before %s", specs[i-1].Name, spec.Name)
		}
		t.Run(string(spec.Name), func(t *testing.T) {
			if !nameRE.MatchString(string(spec.Name)) {
				t.Errorf("name is not written <session>.<conclusion>")
			}
			first, second := spec.New(), spec.New()
			if first.ResultKind() != spec.Name {
				t.Errorf("New().ResultKind() = %s", first.ResultKind())
			}
			if first == second {
				t.Errorf("New returned the same value twice")
			}
			looked, ok := Lookup(spec.Name)
			if !ok || looked.Name != spec.Name || looked.RepliesRequired != spec.RepliesRequired || !bytes.Equal(looked.Schema, spec.Schema) {
				t.Errorf("Lookup returned %+v, %v", looked, ok)
			}
			var schema struct {
				Dialect              string   `json:"$schema"`
				Type                 string   `json:"type"`
				Required             []string `json:"required"`
				AdditionalProperties *bool    `json:"additionalProperties"`
				Properties           map[string]struct {
					Const *string `json:"const"`
				} `json:"properties"`
			}
			if err := json.Unmarshal(spec.Schema, &schema); err != nil {
				t.Fatalf("schema is not JSON: %v", err)
			}
			if schema.Dialect != schemaDialect || schema.Type != "object" {
				t.Errorf("schema has $schema %q and type %q", schema.Dialect, schema.Type)
			}
			if schema.AdditionalProperties == nil || *schema.AdditionalProperties {
				t.Errorf("schema allows members outside the type")
			}
			if c := schema.Properties["kind"].Const; c == nil || *c != string(spec.Name) {
				t.Errorf("schema does not fix kind to %s", spec.Name)
			}
			if !slices.Contains(schema.Required, "kind") {
				t.Errorf("schema does not require kind")
			}
			if slices.Contains(schema.Required, "replies") != spec.RepliesRequired {
				t.Errorf("schema requires replies: %v, RepliesRequired: %v", !spec.RepliesRequired, spec.RepliesRequired)
			}
			compileSchema(t, spec.Schema)
		})
	}

	t.Run("schema bytes are stable and each caller's own", func(t *testing.T) {
		before := All()[0]
		before.Schema[0] = 'x'
		after, _ := Lookup(before.Name)
		if !bytes.Equal(after.Schema, All()[0].Schema) || after.Schema[0] != '{' {
			t.Errorf("a caller's change reached the registry or two calls differ")
		}
	})

	t.Run("an unknown name", func(t *testing.T) {
		if _, ok := Lookup("sample.not_registered"); ok {
			t.Errorf("Lookup found an unregistered kind")
		}
	})

	t.Run("refused registrations", func(t *testing.T) {
		for _, c := range []struct {
			name    string
			entries []kindEntry
			want    string
		}{
			{"a name registered twice", []kindEntry{
				entryFor[sampleRules]("sample.rules", repliesOptional),
				entryFor[sampleRules]("sample.rules", repliesOptional),
			}, "registered twice"},
			{"a name not written <session>.<conclusion>", []kindEntry{entryFor[sampleRules]("Sample.Rules", repliesOptional)}, "is not written"},
			{"a type reporting another kind", []kindEntry{entryFor[AssistantReply]("assistant.other", repliesRequired)}, "reports kind"},
			{"a type without Envelope", []kindEntry{entryFor[noEnvelope]("sample.no_envelope", repliesOptional)}, "does not embed Envelope"},
			{"a type declaring its own kind member", []kindEntry{entryFor[ownKindMember]("sample.own_kind", repliesOptional)}, "belongs to Envelope"},
		} {
			t.Run(c.name, func(t *testing.T) {
				_, err := newRegistry(c.entries)
				if err == nil || !strings.Contains(err.Error(), c.want) {
					t.Errorf("error %v, want one containing %q", err, c.want)
				}
			})
		}
	})
}

// TestDecode checks that Decode returns the kind's Go type, matches its
// errors to ErrUnknownKind and ErrMalformed with the offending member named,
// and decodes what a schema counts as an integer or a time.
func TestDecode(t *testing.T) {
	t.Run("typed result", func(t *testing.T) {
		res, err := Decode([]byte(assistantDoc))
		if err != nil {
			t.Fatalf("Decode: %v", err)
		}
		reply, ok := res.(*AssistantReply)
		if !ok {
			t.Fatalf("Decode returned %T", res)
		}
		want := []Reply{{To: "q1", Text: "an answer"}}
		if reply.Kind != KindAssistantReply || !reflect.DeepEqual(reply.Replies, want) {
			t.Errorf("decoded %+v", reply)
		}
		if res.ResultKind() != KindAssistantReply || !reflect.DeepEqual(res.ResultReplies(), want) {
			t.Errorf("ResultKind %s, ResultReplies %+v", res.ResultKind(), res.ResultReplies())
		}
	})

	for _, c := range []struct {
		name string
		doc  string
	}{
		{"a missing kind", `{"replies": [{"to": "q1", "text": "an answer"}]}`},
		{"a kind that is not a string", `{"kind": 1}`},
		{"a null kind", `{"kind": null}`},
		{"an unregistered kind", `{"kind": "assistant.other"}`},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := Decode([]byte(c.doc))
			if !errors.Is(err, ErrUnknownKind) {
				t.Errorf("error %v, want ErrUnknownKind", err)
			}
		})
	}

	// message is a part of the error's message; pointer is the Pointer of the
	// *PointerError, empty when Decode cannot locate the problem.
	for _, c := range []struct {
		name    string
		doc     string
		message string
		pointer string
	}{
		{"not JSON", `{"kind": `, "", ""},
		{"not an object", `["assistant.reply"]`, "", ""},
		{"trailing data", assistantDoc + ` {}`, "", ""},
		{"trailing garbage", assistantDoc + ` x`, "", ""},
		{"an unknown member", `{"kind": "assistant.reply", "replies": [{"to": "q1", "text": "a"}], "colour": "red"}`, "/colour", "/colour"},
		{"an unknown nested member", `{"kind": "assistant.reply", "replies": [{"to": "q1", "text": "a", "colour": "red"}]}`, "/replies/0/colour", "/replies/0/colour"},
		{"a member name in another case", `{"kind": "assistant.reply", "Replies": [{"to": "q1", "text": "a"}]}`, "/Replies", "/Replies"},
		{"a member name that needs escaping", `{"kind": "assistant.reply", "replies": [{"to": "q1", "text": "a"}], "a/b~c": 1}`, "/a~1b~0c", "/a~1b~0c"},
		{"a list of the wrong type", `{"kind": "assistant.reply", "replies": "a"}`, "/replies", "/replies"},
		{"a nested string of the wrong type", `{"kind": "assistant.reply", "replies": [{"to": "q1", "text": 1}]}`, "/replies/0/text", "/replies/0/text"},
		{"a repeated local identifier", `{"kind": "sample.duplicates", "entries": [{"ref": "a"}, {"ref": "b"}, {"ref": "a"}]}`, `malformed result: /entries/2/ref: ref "a" repeats /entries/0/ref`, "/entries/2/ref"},
		{"a fractional integer", `{"kind": "sample.rules", "count": 1.5}`, "/count", "/count"},
		{"an integer out of range", `{"kind": "sample.rules", "count": 1e30}`, "/count", "/count"},
		{"an integer with a huge exponent", `{"kind": "sample.rules", "count": 1e-999999999999}`, "/count", "/count"},
		{"an integer above the safe range", `{"kind": "sample.rules", "count": 9007199254740992}`, "/count", "/count"},
		{"an integer below the safe range", `{"kind": "sample.rules", "count": -9007199254740992}`, "/count", "/count"},
		{"an integer above the safe range with a zero fraction", `{"kind": "sample.rules", "count": 9007199254740992.0}`, "/count", "/count"},
		{"an integer above the safe range with an exponent", `{"kind": "sample.rules", "count": 9007200000000000e0}`, "/count", "/count"},
		{"a null required member", `{"kind": "sample.rules", "title": null}`, "malformed result: /title: null is not a value", "/title"},
		{"a null optional member", `{"kind": "sample.rules", "right": null}`, "/right", "/right"},
		{"a time that does not exist", `{"kind": "sample.rules", "at": "2027-02-30T00:00:00Z"}`, "/at", "/at"},
		{"a time that is not a string", `{"kind": "sample.rules", "at": 1}`, "malformed result: /at: want a string", "/at"},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := testRegistry(t).decode([]byte(c.doc))
			if !errors.Is(err, ErrMalformed) || !strings.Contains(err.Error(), c.message) {
				t.Errorf("error %v, want ErrMalformed naming %q", err, c.message)
			}
			if c.pointer != "" {
				checkPointer(t, err, c.pointer)
				return
			}
			if pe := (*PointerError)(nil); errors.As(err, &pe) {
				t.Errorf("error %v locates the problem at %q, want no location", err, pe.Pointer)
			}
		})
	}

	t.Run("distinct local identifiers", func(t *testing.T) {
		res, err := testRegistry(t).decode([]byte(`{"kind": "sample.duplicates", "entries": [{"ref": "a"}, {"ref": "b"}]}`))
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		if got := res.(*sampleDuplicates).Entries; len(got) != 2 {
			t.Errorf("decoded entries %+v", got)
		}
	})

	for _, c := range []struct {
		literal string
		want    int64
	}{
		{"2.0", 2},
		{"20e-1", 2},
		{"0.002E3", 2},
		{"-0.0", 0},
		{"9007199254740991", 9007199254740991},
		{"-9007199254740991", -9007199254740991},
	} {
		t.Run("the integer "+c.literal, func(t *testing.T) {
			res, err := testRegistry(t).decode([]byte(`{"kind": "sample.rules", "count": ` + c.literal + `}`))
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			if got := res.(*sampleRules).Count; got != c.want {
				t.Errorf("count %d, want %d", got, c.want)
			}
		})
	}

	t.Run("a time written with escapes", func(t *testing.T) {
		res, err := testRegistry(t).decode([]byte(`{"kind": "sample.rules", "at": "2027-01-01T00:00:00\u005a"}`))
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		if got := res.(*sampleRules).At; !got.Equal(time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)) {
			t.Errorf("at %v", got)
		}
	})
}

// testRegistry registers the assistant kind and the test-only kinds.
func testRegistry(t *testing.T) *registry {
	t.Helper()
	r, err := newRegistry([]kindEntry{
		entryFor[AssistantReply](KindAssistantReply, repliesRequired),
		entryFor[sampleRules]("sample.rules", repliesOptional),
		entryFor[sampleDuplicates]("sample.duplicates", repliesOptional),
	})
	if err != nil {
		t.Fatalf("newRegistry: %v", err)
	}
	return r
}

// checkPointer fails unless err is a *PointerError at want that wraps
// ErrMalformed and whose message names want.
func checkPointer(t *testing.T, err error, want string) {
	t.Helper()
	var pe *PointerError
	if !errors.As(err, &pe) || pe.Pointer != want || !errors.Is(err, ErrMalformed) || !strings.Contains(err.Error(), want) {
		t.Errorf("error %v, want a *PointerError at %s that wraps ErrMalformed", err, want)
	}
}

// TestAssistantKinds checks the form of assistant.reply: at least one reply
// and no other member.
func TestAssistantKinds(t *testing.T) {
	spec, ok := Lookup(KindAssistantReply)
	if !ok {
		t.Fatal("assistant.reply is not registered")
	}
	if !spec.RepliesRequired {
		t.Errorf("assistant.reply does not require replies")
	}
	noop := func(map[string]any) {}
	checkSchemaCases(t, spec.Schema, assistantDoc, []schemaCase{
		{"one reply", noop, true},
		{"two replies", set("replies", list(obj("to", "q1", "text", "a"), obj("to", "q2", "text", "b"))), true},
		{"replies missing", del("replies"), false},
		{"replies empty", set("replies", list()), false},
		{"replies null", set("replies", nil), false},
		{"another member", set("note", "n"), false},
		{"another kind's member", set("reason", "r"), false},
		{"a reply without to", set("replies", list(obj("text", "a"))), false},
		{"a reply with empty text", set("replies", list(obj("to", "q1", "text", ""))), false},
		{"another kind name", set("kind", "engineer.reply_only"), false},
	})
}
