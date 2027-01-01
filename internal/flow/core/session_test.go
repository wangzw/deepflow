package core_test

import (
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

var briefAt = time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)

func engineerItem() core.CarriedItem {
	return core.CarriedItem{Kind: core.CarriedEngineerItem, Engineer: flow.EngineerItemIssueList, Since: briefAt}
}

func queueEntry() core.CarriedItem { return core.CarriedItem{Kind: core.CarriedQueueEntry, No: 3} }

// fullBriefs holds, per purpose, a brief with every field the purpose uses.
func fullBriefs() map[core.RunPurpose]core.SessionBrief {
	common := func(p core.RunPurpose, carried ...core.CarriedItem) core.SessionBrief {
		return core.SessionBrief{
			Purpose: p, Session: ids.New[ids.SessionID](), Reason: "why", Task: "what", Carried: carried,
			Materials: []core.Material{{Name: "notes.md", Text: "text"}},
		}
	}
	with := func(b core.SessionBrief, edit func(*core.SessionBrief)) core.SessionBrief { edit(&b); return b }
	architect := func(p core.RunPurpose) core.SessionBrief {
		return with(common(p, queueEntry(), core.CarriedItem{Kind: core.CarriedMailboxEntry, Mailbox: flow.MailboxLanded, Since: briefAt}),
			func(b *core.SessionBrief) {
				b.Checkout, b.EndedArchitect = true, port.EndedArchitectReopen
				b.Matter, b.Origin, b.Units = "matter", flow.OriginQuestion, []ids.ItemID{ids.New[ids.ItemID]()}
				b.Ref, b.First = "ref", true
			})
	}
	reviewer := func(p core.RunPurpose) core.SessionBrief {
		return with(common(p), func(b *core.SessionBrief) { b.Submission, b.Worktree = ids.New[ids.SubmissionID](), true })
	}
	return map[core.RunPurpose]core.SessionBrief{
		core.PurposeEngineerImplement: with(common(core.PurposeEngineerImplement, engineerItem()), func(b *core.SessionBrief) {
			b.PlanVersion, b.Checkout, b.Worktree = 2, true, true
			b.Start = &core.BranchStart{Commit: "abc", Included: []ids.ItemID{ids.New[ids.ItemID]()}}
		}),
		core.PurposeEngineerCollate: with(common(core.PurposeEngineerCollate, engineerItem()), func(b *core.SessionBrief) {
			b.PlanVersion, b.Checkout, b.Worktree = 2, true, true
		}),
		core.PurposeEngineerHandleReport: with(common(core.PurposeEngineerHandleReport, engineerItem()), func(b *core.SessionBrief) { b.Checkout, b.Worktree = true, true }),
		core.PurposeEngineerReplyOnly: with(common(core.PurposeEngineerReplyOnly,
			core.CarriedItem{Kind: core.CarriedDelivery, Delivery: core.DeliveryAnswer, Ref: "q1"}), func(b *core.SessionBrief) { b.Checkout, b.Worktree = true, true }),
		core.PurposeReview:             with(reviewer(core.PurposeReview), func(b *core.SessionBrief) { b.PlanVersion, b.Checkout = 4, true }),
		core.PurposeReReview:           with(reviewer(core.PurposeReReview), func(b *core.SessionBrief) { b.PlanVersion, b.Checkout = 4, true }),
		core.PurposeFixCheck:           reviewer(core.PurposeFixCheck),
		core.PurposeArchitectWork:      architect(core.PurposeArchitectWork),
		core.PurposeArchitectReplyOnly: architect(core.PurposeArchitectReplyOnly),
		core.PurposeDispatcherCollate: with(common(core.PurposeDispatcherCollate,
			core.CarriedItem{Kind: core.CarriedDispatcherEntry, No: 5}), func(b *core.SessionBrief) {
			b.Checkout, b.PlanVersion, b.DispatcherKind, b.Batches = true, 3, flow.DispatcherCollation, []int64{7, 8}
		}),
		core.PurposeDispatcherInvestigate: with(common(core.PurposeDispatcherInvestigate,
			core.CarriedItem{Kind: core.CarriedDispatcherEntry, Ref: "fault-1"}), func(b *core.SessionBrief) {
			b.Checkout, b.DispatcherKind = true, flow.DispatcherFaultInvestigation
		}),
		core.PurposeTriage: with(common(core.PurposeTriage), func(b *core.SessionBrief) { b.Checkout = true }),
	}
}

func TestRunPurpose(t *testing.T) {
	want := map[core.RunPurpose]struct {
		role  port.SessionKind
		start core.ActionKind
	}{
		core.PurposeEngineerImplement:     {port.SessionKindEngineer, core.ActionStartEngineer},
		core.PurposeEngineerCollate:       {port.SessionKindEngineer, core.ActionStartEngineer},
		core.PurposeEngineerHandleReport:  {port.SessionKindEngineer, core.ActionStartEngineer},
		core.PurposeEngineerReplyOnly:     {port.SessionKindEngineer, core.ActionStartEngineer},
		core.PurposeReview:                {port.SessionKindReviewer, core.ActionStartReview},
		core.PurposeReReview:              {port.SessionKindReviewer, core.ActionStartReview},
		core.PurposeFixCheck:              {port.SessionKindReviewer, core.ActionExportAndCheckFix},
		core.PurposeArchitectWork:         {port.SessionKindArchitect, core.ActionStartArchitect},
		core.PurposeArchitectReplyOnly:    {port.SessionKindArchitect, core.ActionStartArchitect},
		core.PurposeDispatcherCollate:     {port.SessionKindDispatcher, core.ActionStartDispatcher},
		core.PurposeDispatcherInvestigate: {port.SessionKindDispatcher, core.ActionStartDispatcher},
		core.PurposeTriage:                {port.SessionKindTriager, core.ActionStartTriage},
	}
	values := core.RunPurpose("").Values()
	if len(values) != len(want) {
		t.Fatalf("Values has %d purposes, want %d", len(values), len(want))
	}
	for _, p := range values {
		w, ok := want[p]
		if !ok {
			t.Fatalf("unexpected purpose %s", p)
		}
		if got, err := core.ParseRunPurpose(p.String()); err != nil || got != p || !p.Valid() {
			t.Errorf("ParseRunPurpose(%q) = %q, %v", p, got, err)
		}
		if p.Role() != w.role || p.StartKind() != w.start {
			t.Errorf("%s: role %q start %q, want %q %q", p, p.Role(), p.StartKind(), w.role, w.start)
		}
		if !p.StartKind().Props().StartsSession {
			t.Errorf("%s: start kind %s starts no session", p, p.StartKind())
		}
	}
	if _, err := core.ParseRunPurpose("engineer"); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("ParseRunPurpose of an unknown text: %v", err)
	}
	bad := core.RunPurpose("nope")
	if bad.Valid() || bad.Role() != "" || bad.StartKind() != "" {
		t.Errorf("invalid purpose reads as valid: %q %q", bad.Role(), bad.StartKind())
	}
}

// briefFieldSetters sets each optional field of a SessionBrief to a
// non-zero value, by the name Validate gives it.
var briefFieldSetters = map[string]func(*core.SessionBrief){
	"Submission":     func(b *core.SessionBrief) { b.Submission = "s" },
	"PlanVersion":    func(b *core.SessionBrief) { b.PlanVersion = 1 },
	"Checkout":       func(b *core.SessionBrief) { b.Checkout = true },
	"Worktree":       func(b *core.SessionBrief) { b.Worktree = true },
	"Reason":         func(b *core.SessionBrief) { b.Reason = "why" },
	"Task":           func(b *core.SessionBrief) { b.Task = "what" },
	"Carried":        func(b *core.SessionBrief) { b.Carried = []core.CarriedItem{queueEntry()} },
	"Materials":      func(b *core.SessionBrief) { b.Materials = []core.Material{{Name: "n", Text: "t"}} },
	"EndedArchitect": func(b *core.SessionBrief) { b.EndedArchitect = port.EndedArchitectReopen },
	"Start":          func(b *core.SessionBrief) { b.Start = &core.BranchStart{} },
	"Matter":         func(b *core.SessionBrief) { b.Matter = "m" },
	"Origin":         func(b *core.SessionBrief) { b.Origin = flow.OriginQuestion },
	"Units":          func(b *core.SessionBrief) { b.Units = []ids.ItemID{ids.New[ids.ItemID]()} },
	"Ref":            func(b *core.SessionBrief) { b.Ref = "r" },
	"First":          func(b *core.SessionBrief) { b.First = true },
	"DispatcherKind": func(b *core.SessionBrief) { b.DispatcherKind = flow.DispatcherCollation },
	"Batches":        func(b *core.SessionBrief) { b.Batches = []int64{1} },
}

// briefFieldsUsed lists, per purpose, the optional fields it uses; every other
// field is refused.
func briefFieldsUsed() map[core.RunPurpose][]string {
	common := []string{"Reason", "Task", "Carried", "Materials"}
	with := func(more ...string) []string { return append(append([]string{}, common...), more...) }
	architect := with("Checkout", "EndedArchitect", "Matter", "Origin", "Units", "Ref", "First")
	return map[core.RunPurpose][]string{
		core.PurposeEngineerImplement:     with("PlanVersion", "Checkout", "Worktree", "Start"),
		core.PurposeEngineerCollate:       with("PlanVersion", "Checkout", "Worktree"),
		core.PurposeEngineerHandleReport:  with("Checkout", "Worktree"),
		core.PurposeEngineerReplyOnly:     with("Checkout", "Worktree"),
		core.PurposeReview:                with("Submission", "PlanVersion", "Checkout", "Worktree"),
		core.PurposeReReview:              with("Submission", "PlanVersion", "Checkout", "Worktree"),
		core.PurposeFixCheck:              with("Submission", "Worktree"),
		core.PurposeArchitectWork:         architect,
		core.PurposeArchitectReplyOnly:    architect,
		core.PurposeDispatcherCollate:     with("Checkout", "PlanVersion", "DispatcherKind", "Batches"),
		core.PurposeDispatcherInvestigate: with("Checkout", "DispatcherKind"),
		core.PurposeTriage:                with("Checkout"),
	}
}

func TestSessionBriefValidate(t *testing.T) {
	for p, b := range fullBriefs() {
		if err := b.Validate(); err != nil {
			t.Errorf("%s: full brief refused: %v", p, err)
		}
		if err := (core.SessionBrief{Purpose: p}).Validate(); err != nil {
			t.Errorf("%s: bare brief refused: %v", p, err)
		}
	}
	used := briefFieldsUsed()
	if len(used) != len(fullBriefs()) {
		t.Fatalf("briefFieldsUsed has %d purposes, fullBriefs %d", len(used), len(fullBriefs()))
	}
	for p, fields := range used {
		inUse := map[string]bool{}
		for _, f := range fields {
			inUse[f] = true
		}
		for name, set := range briefFieldSetters {
			b := core.SessionBrief{Purpose: p}
			set(&b)
			err := b.Validate()
			switch {
			case inUse[name] && errors.Is(err, core.ErrInvalid) && strings.Contains(err.Error(), "field "+name):
				t.Errorf("%s: field %s refused, want allowed: %v", p, name, err)
			case !inUse[name] && (!errors.Is(err, core.ErrInvalid) || !strings.Contains(err.Error(), "field "+name)):
				t.Errorf("%s: field %s: Validate = %v, want ErrInvalid naming the field", p, name, err)
			}
		}
	}
	bad := func(edit func(*core.SessionBrief)) core.SessionBrief {
		b := fullBriefs()[core.PurposeEngineerImplement]
		edit(&b)
		return b
	}
	for name, tc := range map[string]struct {
		brief core.SessionBrief
		field string
	}{
		"purpose not valid":       {core.SessionBrief{Purpose: "nope"}, "purpose"},
		"purpose missing":         {core.SessionBrief{}, "purpose"},
		"submission for engineer": {bad(func(b *core.SessionBrief) { b.Submission = "s" }), "Submission"},
		"matter for engineer":     {bad(func(b *core.SessionBrief) { b.Matter = "m" }), "Matter"},
		"batches for engineer":    {bad(func(b *core.SessionBrief) { b.Batches = []int64{1} }), "Batches"},
		"start for review": {func() core.SessionBrief {
			b := fullBriefs()[core.PurposeReview]
			b.Start = &core.BranchStart{}
			return b
		}(), "Start"},
		"negative version":  {bad(func(b *core.SessionBrief) { b.PlanVersion = -1 }), "plan version"},
		"carried not valid": {bad(func(b *core.SessionBrief) { b.Carried = []core.CarriedItem{{Kind: "x"}} }), "carried 0"},
		"carried missing time": {bad(func(b *core.SessionBrief) {
			b.Carried = []core.CarriedItem{{Kind: core.CarriedEngineerItem, Engineer: flow.EngineerItemIssueList}}
		}), "carried 0"},
		"carried stray field": {bad(func(b *core.SessionBrief) {
			c := engineerItem()
			c.No = 1
			b.Carried = []core.CarriedItem{c}
		}), "carried 0"},
		"queue entry for engineer": {bad(func(b *core.SessionBrief) { b.Carried = []core.CarriedItem{queueEntry()} }), "carried 0"},
		"engineer item for architect": {func() core.SessionBrief {
			b := fullBriefs()[core.PurposeArchitectWork]
			b.Carried = []core.CarriedItem{engineerItem()}
			return b
		}(), "carried 0"},
		"ended architect not valid": {func() core.SessionBrief {
			b := fullBriefs()[core.PurposeArchitectWork]
			b.EndedArchitect = "x"
			return b
		}(), "ended architect"},
		"origin not valid": {func() core.SessionBrief {
			b := fullBriefs()[core.PurposeArchitectWork]
			b.Origin = "x"
			return b
		}(), "origin"},
		"dispatcher kind not valid": {func() core.SessionBrief {
			b := fullBriefs()[core.PurposeDispatcherCollate]
			b.DispatcherKind = "x"
			return b
		}(), "dispatcher kind"},
		"start on a unit without a commit": {bad(func(b *core.SessionBrief) { b.Start = &core.BranchStart{Source: wtUnit} }), "start on unit"},
	} {
		err := tc.brief.Validate()
		if !errors.Is(err, core.ErrInvalid) || !strings.Contains(err.Error(), tc.field) {
			t.Errorf("%s: Validate = %v, want ErrInvalid naming %q", name, err, tc.field)
		}
	}
}

func TestSessionBriefRoundTrip(t *testing.T) {
	for p, b := range fullBriefs() {
		raw, err := core.EncodeSessionBrief(b)
		if err != nil {
			t.Fatalf("%s: encode: %v", p, err)
		}
		a := core.Action{Kind: p.StartKind(), Payload: raw}
		got, err := core.DecodeSessionBrief(a)
		if err != nil {
			t.Fatalf("%s: decode: %v", p, err)
		}
		if !reflect.DeepEqual(got, b) {
			t.Errorf("%s: round trip gave %+v, want %+v", p, got, b)
		}
	}
	if _, err := core.EncodeSessionBrief(core.SessionBrief{Purpose: "nope"}); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("encode of an invalid brief: %v", err)
	}
	raw, err := core.EncodeSessionBrief(core.SessionBrief{Purpose: core.PurposeReview})
	if err != nil {
		t.Fatal(err)
	}
	for name, a := range map[string]core.Action{
		"kind starts no session": {Kind: core.ActionStopRun, Payload: raw},
		"advancing, no session":  {Kind: core.ActionHandOver, Payload: raw},
		"purpose of another":     {Kind: core.ActionStartEngineer, Payload: raw},
		"payload empty":          {Kind: core.ActionStartReview},
		"payload not a brief":    {Kind: core.ActionStartReview, Payload: json.RawMessage(`[1]`)},
		"payload not valid":      {Kind: core.ActionStartReview, Payload: json.RawMessage(`{"Purpose":"review","Matter":"m"}`)},
	} {
		if _, err := core.DecodeSessionBrief(a); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("%s: DecodeSessionBrief = %v, want ErrInvalid", name, err)
		}
	}
}

func TestSessionStartedRoundTrip(t *testing.T) {
	s := core.SessionStarted{
		Session: ids.New[ids.SessionID](), Run: ids.New[ids.RunID](), Purpose: core.PurposeEngineerImplement,
		PlanVersion: 2, Carried: []core.CarriedItem{engineerItem()},
		Start:       &core.BranchStart{Commit: "abc", NotIncluded: []ids.ItemID{ids.New[ids.ItemID]()}},
		StartCommit: "c1", CheckoutCommit: "c2", Fetched: true,
	}
	raw, err := core.EncodeSessionStarted(s)
	if err != nil {
		t.Fatal(err)
	}
	got, err := core.DecodeSessionStarted(core.ActionOutcome{Status: core.StatusDone, Data: raw})
	if err != nil || !reflect.DeepEqual(got, s) {
		t.Fatalf("round trip gave %+v, %v, want %+v", got, err, s)
	}
	for name, bad := range map[string]core.SessionStarted{
		"no session":       {Run: s.Run, Purpose: s.Purpose},
		"no run":           {Session: s.Session, Purpose: s.Purpose},
		"purpose":          {Session: s.Session, Run: s.Run, Purpose: "x"},
		"negative version": {Session: s.Session, Run: s.Run, Purpose: s.Purpose, PlanVersion: -1},
		"carried for role": {Session: s.Session, Run: s.Run, Purpose: core.PurposeReview, Carried: []core.CarriedItem{engineerItem()}},
	} {
		if _, err := core.EncodeSessionStarted(bad); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("%s: encode = %v, want ErrInvalid", name, err)
		}
	}
	for name, data := range map[string]json.RawMessage{"empty": nil, "not an object": json.RawMessage(`3`), "no session": json.RawMessage(`{}`)} {
		if _, err := core.DecodeSessionStarted(core.ActionOutcome{Status: core.StatusDone, Data: data}); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("%s: decode = %v, want ErrInvalid", name, err)
		}
	}
}

func TestSessionStartedWithheld(t *testing.T) {
	s := core.SessionStarted{
		Session: ids.New[ids.SessionID](), Run: ids.New[ids.RunID](), Purpose: core.PurposeEngineerCollate,
		Withheld: []string{"DEPLOY_KEY", "NPM_TOKEN"},
	}
	raw, err := core.EncodeSessionStarted(s)
	if err != nil {
		t.Fatal(err)
	}
	got, err := core.DecodeSessionStarted(core.ActionOutcome{Status: core.StatusDone, Data: raw})
	if err != nil || !reflect.DeepEqual(got, s) {
		t.Fatalf("round trip gave %+v, %v, want %+v", got, err, s)
	}
	for name, edit := range map[string]func(*core.SessionStarted){
		"review purpose":    func(s *core.SessionStarted) { s.Purpose = core.PurposeReview },
		"architect purpose": func(s *core.SessionStarted) { s.Purpose = core.PurposeArchitectWork },
		"empty name":        func(s *core.SessionStarted) { s.Withheld = []string{"A", ""} },
		"repeated name":     func(s *core.SessionStarted) { s.Withheld = []string{"A", "B", "A"} },
	} {
		bad := s
		edit(&bad)
		if _, err := core.EncodeSessionStarted(bad); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("%s: encode = %v, want ErrInvalid", name, err)
		}
		data, err := json.Marshal(bad)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := core.DecodeSessionStarted(core.ActionOutcome{Status: core.StatusDone, Data: data}); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("%s: decode = %v, want ErrInvalid", name, err)
		}
	}
}

func TestCredentialsMissingRoundTrip(t *testing.T) {
	names := []string{"DEPLOY_KEY", "NPM_TOKEN"}
	raw, err := core.EncodeCredentialsMissing(names)
	if err != nil {
		t.Fatal(err)
	}
	got, err := core.DecodeCredentialsMissing(core.ActionOutcome{Status: core.StatusCredentialsMissing, Data: raw})
	if err != nil || !slices.Equal(got.Names, names) {
		t.Fatalf("round trip gave %+v, %v, want %v", got, err, names)
	}
	for name, bad := range map[string][]string{"none": nil, "empty name": {"A", ""}, "repeated name": {"A", "A"}} {
		if _, err := core.EncodeCredentialsMissing(bad); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("encode %s = %v, want ErrInvalid", name, err)
		}
	}
	for name, o := range map[string]core.ActionOutcome{
		"another status": {Status: core.StatusFailed, Data: raw},
		"no data":        {Status: core.StatusCredentialsMissing},
		"not an object":  {Status: core.StatusCredentialsMissing, Data: json.RawMessage(`3`)},
		"no name":        {Status: core.StatusCredentialsMissing, Data: json.RawMessage(`{"Names":[]}`)},
		"empty name":     {Status: core.StatusCredentialsMissing, Data: json.RawMessage(`{"Names":[""]}`)},
	} {
		if _, err := core.DecodeCredentialsMissing(o); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("decode %s = %v, want ErrInvalid", name, err)
		}
	}
}

func TestAllowedKinds(t *testing.T) {
	names := func(ks ...kinds.Name) []kinds.Name { return ks }
	for _, tc := range []struct {
		brief core.SessionBrief
		want  []kinds.Name
	}{
		{core.SessionBrief{Purpose: core.PurposeEngineerImplement}, names(kinds.KindEngineerSubmit, kinds.KindEngineerReport,
			kinds.KindEngineerRevisit, kinds.KindEngineerBlocked, kinds.KindEngineerWait, kinds.KindEngineerNeedWorktree)},
		{core.SessionBrief{Purpose: core.PurposeEngineerImplement, Worktree: true}, names(kinds.KindEngineerSubmit, kinds.KindEngineerReport,
			kinds.KindEngineerRevisit, kinds.KindEngineerBlocked, kinds.KindEngineerWait)},
		{core.SessionBrief{Purpose: core.PurposeEngineerCollate}, names(kinds.KindEngineerNoRework, kinds.KindEngineerRework, kinds.KindEngineerWait)},
		{core.SessionBrief{Purpose: core.PurposeEngineerHandleReport}, names(kinds.KindEngineerMechanicalFix, kinds.KindEngineerSubstantive,
			kinds.KindEngineerBlocked, kinds.KindEngineerWait)},
		{core.SessionBrief{Purpose: core.PurposeEngineerReplyOnly}, names(kinds.KindEngineerReplyOnly)},
		{core.SessionBrief{Purpose: core.PurposeReview}, names(kinds.KindReviewerApprove, kinds.KindReviewerReturn)},
		{core.SessionBrief{Purpose: core.PurposeReReview}, names(kinds.KindReviewerRereviewPass, kinds.KindReviewerRereviewReturn)},
		{core.SessionBrief{Purpose: core.PurposeFixCheck}, names(kinds.KindReviewerFixPass, kinds.KindReviewerFixFail)},
		{core.SessionBrief{Purpose: core.PurposeArchitectWork}, names(kinds.KindArchitectResult)},
		{core.SessionBrief{Purpose: core.PurposeArchitectReplyOnly}, names(kinds.KindArchitectReplyOnly)},
		{core.SessionBrief{Purpose: core.PurposeDispatcherCollate}, names(kinds.KindDispatcherPlanCheck)},
		{core.SessionBrief{Purpose: core.PurposeDispatcherInvestigate}, names(kinds.KindDispatcherRootCause)},
		{core.SessionBrief{Purpose: core.PurposeTriage}, names(kinds.KindTriagerAccept, kinds.KindTriagerRecommend,
			kinds.KindTriagerExisting, kinds.KindTriagerDecline, kinds.KindTriagerInsufficient)},
		{core.SessionBrief{Purpose: "nope"}, nil},
	} {
		got := core.AllowedKinds(tc.brief)
		if !slices.Equal(got, tc.want) {
			t.Errorf("%s worktree %v: AllowedKinds = %v, want %v", tc.brief.Purpose, tc.brief.Worktree, got, tc.want)
		}
		for _, k := range got {
			if prefix, _, _ := strings.Cut(string(k), "."); prefix != string(tc.brief.Purpose.Role()) {
				t.Errorf("%s allows %s, a kind of another role", tc.brief.Purpose, k)
			}
			if _, ok := kinds.Lookup(k); !ok {
				t.Errorf("%s allows %s, which is not registered", tc.brief.Purpose, k)
			}
		}
	}
	// The result is the caller's own copy.
	first := core.AllowedKinds(core.SessionBrief{Purpose: core.PurposeReview})
	first[0] = "changed"
	if got := core.AllowedKinds(core.SessionBrief{Purpose: core.PurposeReview}); got[0] != kinds.KindReviewerApprove {
		t.Errorf("AllowedKinds shares its slice: %v", got)
	}
}
