package sessions

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strconv"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

func mustContainInOrder(t *testing.T, msg string, parts ...string) {
	t.Helper()
	at := 0
	for _, p := range parts {
		i := strings.Index(msg[at:], p)
		if i < 0 {
			t.Errorf("message lacks %q after byte %d:\n%s", p, at, msg)
			return
		}
		at += i + len(p)
	}
}

// TestMessageCarried checks that the message renders every carried kind and
// the matter, with an architect's mailbox entries first.
func TestMessageCarried(t *testing.T) {
	unit := ids.New[ids.ItemID]()
	architect := core.SessionBrief{
		Purpose: core.PurposeArchitectWork, Reason: "reason-text", Task: "task-text",
		Matter: "matter-text", Origin: flow.OriginQuestion, Units: []ids.ItemID{unit}, Ref: "ref-text", First: true,
		Carried: []core.CarriedItem{
			{Kind: core.CarriedQueueEntry, No: 17},
			{Kind: core.CarriedMailboxEntry, Mailbox: flow.MailboxLanded, Since: t0},
			{Kind: core.CarriedDelivery, Delivery: core.DeliveryQuestion, Ref: "question-ref"},
			{Kind: core.CarriedMailboxEntry, Mailbox: flow.MailboxApproved, Since: t0},
		},
	}
	msg := message(architect, situation{}, nil)
	mustContainInOrder(t, msg,
		mailboxSentences[flow.MailboxLanded], mailboxSentences[flow.MailboxApproved],
		"reason-text", "task-text", "matter-text", string(flow.OriginQuestion), string(unit), "ref-text",
	)
	for _, w := range []string{"first", "17", "question-ref", t0.Format("2006-01-02")} {
		if !strings.Contains(msg, w) {
			t.Errorf("architect message lacks %q:\n%s", w, msg)
		}
	}

	engineer := core.SessionBrief{Purpose: core.PurposeEngineerImplement}
	for k := range engineerItemSentences {
		engineer.Carried = append(engineer.Carried, core.CarriedItem{Kind: core.CarriedEngineerItem, Engineer: k, Since: t0})
	}
	for _, d := range core.DeliveryKind("").Values() {
		engineer.Carried = append(engineer.Carried, core.CarriedItem{Kind: core.CarriedDelivery, Delivery: d, Ref: "ref-" + string(d)})
	}
	msg = message(engineer, situation{}, nil)
	for _, c := range engineer.Carried {
		want := engineerItemSentences[c.Engineer]
		if c.Kind == core.CarriedDelivery {
			want = "ref-" + string(c.Delivery)
		}
		if !strings.Contains(msg, want) {
			t.Errorf("engineer message lacks %q:\n%s", want, msg)
		}
	}
	deliveries := map[string]bool{}
	for _, line := range strings.Split(msg, "\n") {
		for _, d := range core.DeliveryKind("").Values() {
			if strings.Contains(line, "ref-"+string(d)) {
				deliveries[strings.ReplaceAll(line, "ref-"+string(d), "REF")] = true
			}
		}
	}
	if len(deliveries) != len(core.DeliveryKind("").Values()) {
		t.Errorf("deliveries of different kinds share a sentence:\n%s", msg)
	}

	dispatcher := core.SessionBrief{
		Purpose: core.PurposeDispatcherCollate, DispatcherKind: flow.DispatcherCollation, Batches: []int64{71, 72},
		Carried: []core.CarriedItem{{Kind: core.CarriedDispatcherEntry, No: 9, Ref: "entry-ref"}},
	}
	msg = message(dispatcher, situation{}, nil)
	for _, w := range []string{string(flow.DispatcherCollation), "71", "72", "9", "entry-ref"} {
		if !strings.Contains(msg, w) {
			t.Errorf("dispatcher message lacks %q:\n%s", w, msg)
		}
	}
}

// declaredConstants returns the values of the string constants of type
// typeName in the Go file at path.
func declaredConstants(t *testing.T, path, typeName string) []string {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	var values []string
	for _, decl := range f.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.CONST {
			continue
		}
		for _, spec := range gen.Specs {
			vs := spec.(*ast.ValueSpec)
			if id, ok := vs.Type.(*ast.Ident); !ok || id.Name != typeName {
				continue
			}
			for _, v := range vs.Values {
				lit, ok := v.(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					t.Fatalf("a %s constant is not a string literal", typeName)
				}
				s, err := strconv.Unquote(lit.Value)
				if err != nil {
					t.Fatal(err)
				}
				values = append(values, s)
			}
		}
	}
	if len(values) == 0 {
		t.Fatalf("no %s constants in %s", typeName, path)
	}
	return values
}

// TestEveryItemKindRendered checks that every engineer item kind and mailbox
// kind flow declares has its own sentence.
func TestEveryItemKindRendered(t *testing.T) {
	const vocabulary = "../../vocabulary.go"
	check := func(typeName string, values []string, valid func(string) bool, sentence func(string) string, n int) {
		seen := map[string]string{}
		for _, v := range values {
			if !valid(v) {
				t.Errorf("%s %q parsed from %s is not valid", typeName, v, vocabulary)
			}
			s := sentence(v)
			switch {
			case s == "":
				t.Errorf("%s %q has no sentence", typeName, v)
			case seen[s] != "":
				t.Errorf("%s %q and %q share a sentence", typeName, v, seen[s])
			}
			seen[s] = v
		}
		if n != len(values) {
			t.Errorf("%d %s sentences for %d kinds", n, typeName, len(values))
		}
	}
	check("EngineerItemKind", declaredConstants(t, vocabulary, "EngineerItemKind"),
		func(v string) bool { return flow.EngineerItemKind(v).Valid() },
		func(v string) string { return engineerItemSentences[flow.EngineerItemKind(v)] }, len(engineerItemSentences))
	check("MailboxKind", declaredConstants(t, vocabulary, "MailboxKind"),
		func(v string) bool { return flow.MailboxKind(v).Valid() },
		func(v string) string { return mailboxSentences[flow.MailboxKind(v)] }, len(mailboxSentences))
}
