package pipeline

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/changelog"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
)

const codecTenant tenant.ID = "tenant-a"

func codecAttributes(title string) *ledger.ItemAttributes {
	return &ledger.ItemAttributes{
		Title: title, Scope: "scope", DoneCriteria: "criteria", Priority: ledger.PriorityHigh,
		Urgent: true, Theme: true,
		IntroducedBy: &ledger.IntroducedBy{Units: []ids.ItemID{"i-1", "i-2"}, Unknown: "none found"},
		Dependencies: []ledger.DependencySpec{
			{On: "i-3", Until: ledger.UntilLanded, Blocks: ledger.BlocksBoard, Reason: "needs it"},
		},
	}
}

// detailFor returns the detail a change of kind k carries, every field of it
// set.
func detailFor(k ledger.ChangeKind) ledger.ChangeDetail {
	var d ledger.ChangeDetail
	switch k {
	case ledger.ChangeEvent, ledger.ChangeEventDeleted:
		d.EventKind = ledger.EventStarted
	case ledger.ChangeEventCorrected, ledger.ChangeDecisionCorrected:
		d.Fields = []string{"note", "reason"}
	case ledger.ChangeItemUpdated:
		d.Fields = []string{"title", "priority"}
		d.ItemBefore, d.ItemAfter = codecAttributes("before"), codecAttributes("after")
	case ledger.ChangeSubmissionUpdated:
		d.PlanVersionBefore, d.PlanVersionAfter, d.Reason = 1, 2, "repointed"
	case ledger.ChangeWaitStarted, ledger.ChangeWaitCancelled:
		d.Counterpart = "i-9"
	case ledger.ChangeHoldPlaced, ledger.ChangeHoldReleased:
		d.HoldReason = "waiting for an answer"
	case ledger.ChangeHoldUpdated:
		d.HoldReason = "waiting for an answer"
		d.AwaitingBefore = &ledger.HoldAwaiting{Pending: "p-1", Change: "answered"}
		d.AwaitingAfter = &ledger.HoldAwaiting{Pending: "p-2"}
	case ledger.ChangeDecisionRecorded:
		d.Source = ledger.DecisionSourceUser
	case ledger.ChangeConstraintMet, ledger.ChangeConstraintUnmet, ledger.ChangeConstraintNeverMet:
		d.Constraint = &ledger.ConstraintKey{
			Kind: ledger.ConstraintDependency, Waiting: "i-1", Counterpart: "i-2",
			Until: ledger.UntilApproved, Blocks: ledger.BlocksStart,
		}
		d.CausedBy = &ledger.EventRef{Item: "i-2", Event: "e-7"}
	case ledger.ChangeHoldItemEnded:
		d.Hold, d.CounterpartStatus = "h-1", ledger.StatusCompleted
	}
	return d
}

func sampleChange(k ledger.ChangeKind) ledger.Change {
	return ledger.Change{
		Number:  41,
		Project: "project-a",
		Item:    "i-1",
		Kind:    k,
		Records: []ledger.RecordRef{{Kind: ledger.RecordKindEvent, ID: "e-1"}, {Kind: ledger.RecordKindHold, ID: "h-1"}},
		At:      time.Date(2026, 5, 6, 7, 8, 9, 123456789, time.UTC),
		By:      ledger.Registrant{Kind: ledger.RegistrantKindRun, Run: "r-1"},
		Detail:  detailFor(k),
	}
}

func entryOf(t *testing.T, c ledger.Change) changelog.Entry {
	t.Helper()
	r, err := encodeChange(codecTenant, c)
	if err != nil {
		t.Fatalf("encode %s: %v", c.Kind, err)
	}
	return changelog.Entry{
		Stream: StreamName, Position: c.Number, Kind: r.Kind, Key: r.Key, Tenant: r.Tenant, Data: r.Data,
	}
}

// TestChangeCodecRoundTrip checks that a change of every kind, with every
// detail field of the kind set, survives encoding and decoding, and that
// zero fields are not stored.
func TestChangeCodecRoundTrip(t *testing.T) {
	kinds := ledger.ChangeKind("").Values()
	if len(kinds) != 22 {
		t.Fatalf("%d change kinds, want 22", len(kinds))
	}
	for _, k := range kinds {
		t.Run(string(k), func(t *testing.T) {
			want := sampleChange(k)
			got, err := decodeChange(entryOf(t, want))
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("round trip\n got %+v\nwant %+v", got, want)
			}
		})
	}

	t.Run("zero fields omitted", func(t *testing.T) {
		c := ledger.Change{
			Project: "p", Kind: ledger.ChangeEventSized, Number: 1,
			By: ledger.Registrant{Kind: ledger.RegistrantKindEngine},
		}
		r, err := encodeChange(codecTenant, c)
		if err != nil {
			t.Fatal(err)
		}
		if want := `{"by":{"kind":"engine"}}`; string(r.Data) != want {
			t.Fatalf("data %s, want %s", r.Data, want)
		}
		got, err := decodeChange(entryOf(t, c))
		if err != nil || !reflect.DeepEqual(got, c) {
			t.Fatalf("got %+v, %v; want %+v", got, err, c)
		}
	})

	t.Run("time is UTC with nanoseconds", func(t *testing.T) {
		c := sampleChange(ledger.ChangeEvent)
		c.At = time.Date(2026, 5, 6, 15, 8, 9, 1, time.FixedZone("x", 8*3600))
		got, err := decodeChange(entryOf(t, c))
		if err != nil {
			t.Fatal(err)
		}
		if !got.At.Equal(c.At) || got.At.Location() != time.UTC || got.At.Nanosecond() != 1 {
			t.Fatalf("At %v, want %v in UTC", got.At, c.At)
		}
	})
}

// TestChangeKey checks the key form, its length for UUID tenants and
// projects, and what it refuses.
func TestChangeKey(t *testing.T) {
	ten := tenant.ID(ids.New[ids.ProjectID]())
	project := ids.New[ids.ProjectID]()
	key, err := changeKey(ten, project)
	if err != nil {
		t.Fatal(err)
	}
	if len(key) != 73 || key != string(ten)+"/"+string(project) {
		t.Fatalf("key %q has %d bytes, want 73 as <tenant>/<project>", key, len(key))
	}
	gotTenant, gotProject, err := splitChangeKey(key)
	if err != nil || gotTenant != ten || gotProject != project {
		t.Fatalf("split: %q %q %v", gotTenant, gotProject, err)
	}

	for _, c := range []struct {
		name    string
		tenant  tenant.ID
		project ids.ProjectID
	}{
		{"empty project", "t", ""},
		{"empty tenant", "", "p"},
		{"slash in project", "t", "a/b"},
		{"slash in tenant", "a/b", "p"},
		{"too long", tenant.ID(strings.Repeat("t", 1000)), ids.ProjectID(strings.Repeat("p", 30))},
	} {
		if _, err := changeKey(c.tenant, c.project); err == nil {
			t.Errorf("%s: key accepted", c.name)
		}
	}
	t.Run("encode rejects", checkEncodeRejects)
	for _, k := range []string{"", "t", "t/", "/p", "t/p/q"} {
		if _, _, err := splitChangeKey(k); err == nil {
			t.Errorf("key %q split", k)
		}
	}
}

func checkEncodeRejects(t *testing.T) {
	ok := sampleChange(ledger.ChangeEvent)
	for name, mod := range map[string]func(*ledger.Change){
		"empty project":      func(c *ledger.Change) { c.Project = "" },
		"invalid kind":       func(c *ledger.Change) { c.Kind = "no-such-kind" },
		"empty kind":         func(c *ledger.Change) { c.Kind = "" },
		"zero registrant":    func(c *ledger.Change) { c.By = ledger.Registrant{} },
		"run without id":     func(c *ledger.Change) { c.By = ledger.Registrant{Kind: ledger.RegistrantKindRun} },
		"engine with run":    func(c *ledger.Change) { c.By = ledger.Registrant{Kind: ledger.RegistrantKindEngine, Run: "r"} },
		"control without id": func(c *ledger.Change) { c.By = ledger.Registrant{Kind: ledger.RegistrantKindControl} },
		"run with control": func(c *ledger.Change) {
			c.By = ledger.Registrant{Kind: ledger.RegistrantKindRun, Run: "r", Control: "c"}
		},
		"invalid record kind": func(c *ledger.Change) { c.Records = []ledger.RecordRef{{Kind: "x", ID: "1"}} },
		"invalid event kind":  func(c *ledger.Change) { c.Detail.EventKind = "bogus" },
		"invalid source":      func(c *ledger.Change) { c.Detail.Source = "bogus" },
		"invalid counterpart status": func(c *ledger.Change) {
			c.Detail.CounterpartStatus = "bogus"
		},
		"invalid priority before": func(c *ledger.Change) {
			c.Detail.ItemBefore = &ledger.ItemAttributes{Priority: "bogus"}
		},
		"invalid priority after": func(c *ledger.Change) {
			c.Detail.ItemAfter = &ledger.ItemAttributes{Priority: "bogus"}
		},
		"invalid dependency until before": func(c *ledger.Change) {
			c.Detail.ItemBefore = &ledger.ItemAttributes{Dependencies: []ledger.DependencySpec{{On: "i-3", Until: "bogus"}}}
		},
		"invalid dependency blocks before": func(c *ledger.Change) {
			c.Detail.ItemBefore = &ledger.ItemAttributes{Dependencies: []ledger.DependencySpec{{On: "i-3", Blocks: "bogus"}}}
		},
		"invalid dependency until after": func(c *ledger.Change) {
			c.Detail.ItemAfter = &ledger.ItemAttributes{Dependencies: []ledger.DependencySpec{{On: "i-3", Until: "bogus"}}}
		},
		"invalid dependency blocks after": func(c *ledger.Change) {
			c.Detail.ItemAfter = &ledger.ItemAttributes{Dependencies: []ledger.DependencySpec{{On: "i-3", Blocks: "bogus"}}}
		},
		"invalid constraint kind": func(c *ledger.Change) {
			c.Detail.Constraint = &ledger.ConstraintKey{Kind: "bogus", Waiting: "i-1", Counterpart: "i-2"}
		},
		"invalid constraint until": func(c *ledger.Change) {
			c.Detail.Constraint = &ledger.ConstraintKey{Kind: ledger.ConstraintDependency, Waiting: "i-1", Counterpart: "i-2", Until: "bogus"}
		},
		"invalid constraint blocks": func(c *ledger.Change) {
			c.Detail.Constraint = &ledger.ConstraintKey{Kind: ledger.ConstraintDependency, Waiting: "i-1", Counterpart: "i-2", Blocks: "bogus"}
		},
	} {
		c := ok
		mod(&c)
		if _, err := encodeChange(codecTenant, c); err == nil {
			t.Errorf("%s: encoded", name)
		}
	}
}

// TestChangeDecodeRejects checks every way an entry can fail to decode, and
// that the error names the position.
func TestChangeDecodeRejects(t *testing.T) {
	good := entryOf(t, sampleChange(ledger.ChangeItemUpdated))
	with := func(f func(*changelog.Entry)) changelog.Entry {
		e := good
		e.Position = 77
		f(&e)
		return e
	}
	patch := func(path ...string) func(*changelog.Entry) {
		return func(e *changelog.Entry) {
			var m map[string]any
			if err := json.Unmarshal(e.Data, &m); err != nil {
				t.Fatal(err)
			}
			cur := m
			for _, p := range path[:len(path)-2] {
				cur = cur[p].(map[string]any)
			}
			cur[path[len(path)-2]] = path[len(path)-1]
			e.Data, _ = json.Marshal(m)
		}
	}
	cases := map[string]changelog.Entry{
		"unknown kind":        with(func(e *changelog.Entry) { e.Kind = "no-such-kind" }),
		"key without project": with(func(e *changelog.Entry) { e.Key = "tenant-a" }),
		"key with empty part": with(func(e *changelog.Entry) { e.Key = "tenant-a/" }),
		"tenant differs":      with(func(e *changelog.Entry) { e.Tenant = "tenant-b" }),
		"malformed json":      with(func(e *changelog.Entry) { e.Data = json.RawMessage(`{"by":`) }),
		"data not an object":  with(func(e *changelog.Entry) { e.Data = json.RawMessage(`[1]`) }),
		"no registrant":       with(func(e *changelog.Entry) { e.Data = json.RawMessage(`{}`) }),
		"registrant kind":     with(patch("by", "kind", "robot")),
		"record kind": with(func(e *changelog.Entry) {
			e.Data = json.RawMessage(`{"by":{"kind":"engine"},"records":[{"kind":"x","id":"1"}]}`)
		}),
		"event kind":         with(patch("event_kind", "bogus")),
		"source":             with(patch("source", "bogus")),
		"counterpart status": with(patch("counterpart_status", "bogus")),
		"priority":           with(patch("item_after", "priority", "bogus")),
		"dependency until": with(func(e *changelog.Entry) {
			e.Data = json.RawMessage(`{"by":{"kind":"engine"},"item_after":{"dependencies":[{"on":"a","until":"bogus"}]}}`)
		}),
		"constraint kind": with(func(e *changelog.Entry) {
			e.Data = json.RawMessage(`{"by":{"kind":"engine"},"constraint":{"kind":"bogus"}}`)
		}),
	}
	for name, e := range cases {
		_, err := decodeChange(e)
		if err == nil {
			t.Errorf("%s: decoded", name)
			continue
		}
		if !strings.Contains(err.Error(), "77") {
			t.Errorf("%s: error %q does not name position 77", name, err)
		}
	}
}
