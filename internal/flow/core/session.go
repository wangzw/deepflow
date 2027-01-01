package core

import (
	"encoding/json"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// RunPurpose is what a run of a session is for; it fixes the role of the
// session, the action kind that starts it and the result kinds it may
// return (design-flow "启动、恢复和结束会话", "会话交回的结果").
type RunPurpose string

// The run purposes.
const (
	PurposeEngineerImplement     RunPurpose = "engineer-implement"
	PurposeEngineerCollate       RunPurpose = "engineer-collate"
	PurposeEngineerHandleReport  RunPurpose = "engineer-handle-report"
	PurposeEngineerReplyOnly     RunPurpose = "engineer-reply-only"
	PurposeReview                RunPurpose = "review"
	PurposeReReview              RunPurpose = "re-review"
	PurposeFixCheck              RunPurpose = "fix-check"
	PurposeArchitectWork         RunPurpose = "architect-work"
	PurposeArchitectReplyOnly    RunPurpose = "architect-reply-only"
	PurposeDispatcherCollate     RunPurpose = "dispatcher-collate"
	PurposeDispatcherInvestigate RunPurpose = "dispatcher-investigate"
	PurposeTriage                RunPurpose = "triage"
)

// briefField is one optional field of a SessionBrief, as a bit.
type briefField uint32

const (
	fSubmission briefField = 1 << iota
	fPlanVersion
	fCheckout
	fWorktree
	fReason
	fTask
	fCarried
	fMaterials
	fEndedArchitect
	fStart
	fMatter
	fOrigin
	fUnits
	fRef
	fFirst
	fDispatcherKind
	fBatches
)

var briefFieldNames = []string{
	"Submission", "PlanVersion", "Checkout", "Worktree", "Reason", "Task", "Carried",
	"Materials", "EndedArchitect", "Start", "Matter", "Origin", "Units", "Ref", "First",
	"DispatcherKind", "Batches",
}

const (
	fCommon    = fReason | fTask | fCarried | fMaterials
	fArchitect = fCommon | fCheckout | fEndedArchitect | fMatter | fOrigin | fUnits | fRef | fFirst
	fReviewer  = fCommon | fSubmission | fWorktree
)

var purposeTable = []struct {
	purpose RunPurpose
	role    port.SessionKind
	start   ActionKind
	fields  briefField
	kinds   []kinds.Name
}{
	{
		PurposeEngineerImplement, port.SessionKindEngineer, ActionStartEngineer, fCommon | fCheckout | fPlanVersion | fWorktree | fStart,
		[]kinds.Name{
			kinds.KindEngineerSubmit, kinds.KindEngineerReport, kinds.KindEngineerRevisit,
			kinds.KindEngineerBlocked, kinds.KindEngineerWait, kinds.KindEngineerNeedWorktree,
		},
	},
	{
		PurposeEngineerCollate, port.SessionKindEngineer, ActionStartEngineer, fCommon | fCheckout | fPlanVersion | fWorktree,
		[]kinds.Name{kinds.KindEngineerNoRework, kinds.KindEngineerRework, kinds.KindEngineerWait},
	},
	{
		PurposeEngineerHandleReport, port.SessionKindEngineer, ActionStartEngineer, fCommon | fCheckout | fWorktree,
		[]kinds.Name{
			kinds.KindEngineerMechanicalFix, kinds.KindEngineerSubstantive,
			kinds.KindEngineerBlocked, kinds.KindEngineerWait,
		},
	},
	{
		PurposeEngineerReplyOnly, port.SessionKindEngineer, ActionStartEngineer, fCommon | fCheckout | fWorktree,
		[]kinds.Name{kinds.KindEngineerReplyOnly},
	},
	{
		PurposeReview, port.SessionKindReviewer, ActionStartReview, fReviewer | fCheckout | fPlanVersion,
		[]kinds.Name{kinds.KindReviewerApprove, kinds.KindReviewerReturn},
	},
	{
		PurposeReReview, port.SessionKindReviewer, ActionStartReview, fReviewer | fCheckout | fPlanVersion,
		[]kinds.Name{kinds.KindReviewerRereviewPass, kinds.KindReviewerRereviewReturn},
	},
	{
		PurposeFixCheck, port.SessionKindReviewer, ActionExportAndCheckFix, fReviewer,
		[]kinds.Name{kinds.KindReviewerFixPass, kinds.KindReviewerFixFail},
	},
	{
		PurposeArchitectWork, port.SessionKindArchitect, ActionStartArchitect, fArchitect,
		[]kinds.Name{kinds.KindArchitectResult},
	},
	{
		PurposeArchitectReplyOnly, port.SessionKindArchitect, ActionStartArchitect, fArchitect,
		[]kinds.Name{kinds.KindArchitectReplyOnly},
	},
	{
		PurposeDispatcherCollate, port.SessionKindDispatcher, ActionStartDispatcher,
		fCommon | fCheckout | fPlanVersion | fDispatcherKind | fBatches,
		[]kinds.Name{kinds.KindDispatcherPlanCheck},
	},
	{
		PurposeDispatcherInvestigate, port.SessionKindDispatcher, ActionStartDispatcher,
		fCommon | fCheckout | fDispatcherKind,
		[]kinds.Name{kinds.KindDispatcherRootCause},
	},
	{
		PurposeTriage, port.SessionKindTriager, ActionStartTriage, fCommon | fCheckout,
		[]kinds.Name{
			kinds.KindTriagerAccept, kinds.KindTriagerRecommend, kinds.KindTriagerExisting,
			kinds.KindTriagerDecline, kinds.KindTriagerInsufficient,
		},
	},
}

var runPurposes = func() []RunPurpose {
	ps := make([]RunPurpose, len(purposeTable))
	for i, row := range purposeTable {
		ps[i] = row.purpose
	}
	return ps
}()

func (p RunPurpose) row() (int, bool) {
	i := slices.Index(runPurposes, p)
	return i, i >= 0
}

// Valid reports whether p is one of the constants.
func (p RunPurpose) Valid() bool { _, ok := p.row(); return ok }

// String returns the text of p.
func (p RunPurpose) String() string { return string(p) }

// Values returns every run purpose in declaration order.
func (RunPurpose) Values() []RunPurpose { return slices.Clone(runPurposes) }

// ParseRunPurpose accepts exactly the texts of the constants; any other text
// is ErrInvalid.
func ParseRunPurpose(s string) (RunPurpose, error) { return parseEnum("run purpose", runPurposes, s) }

// Role returns the kind of session a run of p belongs to, empty when p is not
// valid.
func (p RunPurpose) Role() port.SessionKind {
	if i, ok := p.row(); ok {
		return purposeTable[i].role
	}
	return ""
}

// StartKind returns the kind of action that starts or resumes a session for
// p, empty when p is not valid.
func (p RunPurpose) StartKind() ActionKind {
	if i, ok := p.row(); ok {
		return purposeTable[i].start
	}
	return ""
}

// AllowedKinds returns the result kinds a run started with b may return:
// those of its purpose, without engineer.need_worktree when the unit already
// has a worktree. It is nil for a purpose that is not valid.
func AllowedKinds(b SessionBrief) []kinds.Name {
	i, ok := b.Purpose.row()
	if !ok {
		return nil
	}
	ks := slices.Clone(purposeTable[i].kinds)
	if b.Worktree {
		ks = slices.DeleteFunc(ks, func(k kinds.Name) bool { return k == kinds.KindEngineerNeedWorktree })
	}
	return ks
}

// CarriedKind is the kind of thing a session start carries to the session.
type CarriedKind string

// The carried kinds.
const (
	CarriedEngineerItem    CarriedKind = "engineer-item"
	CarriedQueueEntry      CarriedKind = "queue-entry"
	CarriedMailboxEntry    CarriedKind = "mailbox-entry"
	CarriedDispatcherEntry CarriedKind = "dispatcher-entry"
	CarriedDelivery        CarriedKind = "delivery"
)

var carriedKinds = []CarriedKind{
	CarriedEngineerItem, CarriedQueueEntry, CarriedMailboxEntry, CarriedDispatcherEntry, CarriedDelivery,
}

// Valid reports whether k is one of the constants.
func (k CarriedKind) Valid() bool { return slices.Contains(carriedKinds, k) }

// String returns the text of k.
func (k CarriedKind) String() string { return string(k) }

// Values returns every carried kind in declaration order.
func (CarriedKind) Values() []CarriedKind { return slices.Clone(carriedKinds) }

// ParseCarriedKind accepts exactly the texts of the constants; any other text
// is ErrInvalid.
func ParseCarriedKind(s string) (CarriedKind, error) {
	return parseEnum("carried kind", carriedKinds, s)
}

// CarriedItem is one thing a start carries: an engineer item or a mailbox
// entry by kind and time, a queue or dispatcher entry by number or reference,
// a delivery by kind and reference. Only the fields of its Kind are set.
type CarriedItem struct {
	Kind     CarriedKind
	Engineer flow.EngineerItemKind
	Mailbox  flow.MailboxKind
	Delivery DeliveryKind
	Since    time.Time
	No       int64
	Ref      string
}

func (c CarriedItem) validate(role port.SessionKind) error {
	var (
		ok    bool
		roles []port.SessionKind
	)
	switch c.Kind {
	case CarriedEngineerItem:
		ok = c.Engineer.Valid() && !c.Since.IsZero() && c.Mailbox == "" && c.Delivery == "" && c.No == 0 && c.Ref == ""
		roles = []port.SessionKind{port.SessionKindEngineer}
	case CarriedQueueEntry:
		ok = c.No > 0 && c.Engineer == "" && c.Mailbox == "" && c.Delivery == "" && c.Since.IsZero() && c.Ref == ""
		roles = []port.SessionKind{port.SessionKindArchitect}
	case CarriedMailboxEntry:
		ok = c.Mailbox.Valid() && !c.Since.IsZero() && c.Engineer == "" && c.Delivery == "" && c.No == 0 && c.Ref == ""
		roles = []port.SessionKind{port.SessionKindArchitect}
	case CarriedDispatcherEntry:
		ok = (c.No > 0 || c.Ref != "") && c.Engineer == "" && c.Mailbox == "" && c.Delivery == "" && c.Since.IsZero()
		roles = []port.SessionKind{port.SessionKindDispatcher}
	case CarriedDelivery:
		ok = c.Delivery.Valid() && c.Ref != "" && c.Engineer == "" && c.Mailbox == "" && c.No == 0 && c.Since.IsZero()
	default:
		return invalid("carried item kind %q", c.Kind)
	}
	if !ok {
		return invalid("carried item of kind %s has the wrong fields", c.Kind)
	}
	if roles != nil && !slices.Contains(roles, role) {
		return invalid("carried item of kind %s for a %s session", c.Kind, role)
	}
	return nil
}

// Material is a text the engine composed for a session, handed to it as a
// file: to a judging session, or to an engineer on a resume. It holds no
// repository content.
type Material struct {
	Name, Text string
}

// SessionBrief is the payload of the actions that start or resume a session:
// what the session is for and what the start carries to it. A field is set
// only for the purposes that use it (Validate).
type SessionBrief struct {
	Purpose RunPurpose
	// Session is the session to resume, empty to start a new one.
	Session ids.SessionID
	// Submission is the submission a review or a fix check is about.
	Submission ids.SubmissionID
	// PlanVersion is the plan version handed over, 0 for none.
	PlanVersion int
	// Checkout says the session reads code on the target branch, so the
	// handler moves the shared checkout first; Worktree says the unit has a
	// worktree to give the session. A unit without a worktree has its
	// engineer and reviewers read the shared checkout. A fix check exports
	// the submission and reads no checkout.
	Checkout, Worktree bool
	// Reason and Task say why this run and what to do.
	Reason, Task   string
	Carried        []CarriedItem
	Materials      []Material
	EndedArchitect port.EndedArchitectMode
	// Start is the work branch start the session moves to, nil for none.
	Start *BranchStart
	// Matter, Origin, Units, Ref and First describe the matter an architect
	// run takes up.
	Matter string
	Origin flow.QueueOrigin
	Units  []ids.ItemID
	Ref    string
	First  bool
	// DispatcherKind and Batches say what a dispatcher run collates or
	// investigates.
	DispatcherKind flow.DispatcherKind
	Batches        []int64
}

func (b SessionBrief) fieldsSet() briefField {
	var set briefField
	for f, on := range map[briefField]bool{
		fSubmission: b.Submission != "", fPlanVersion: b.PlanVersion != 0, fCheckout: b.Checkout,
		fWorktree: b.Worktree, fReason: b.Reason != "", fTask: b.Task != "", fCarried: len(b.Carried) > 0,
		fMaterials: len(b.Materials) > 0, fEndedArchitect: b.EndedArchitect != "", fStart: b.Start != nil,
		fMatter: b.Matter != "", fOrigin: b.Origin != "", fUnits: len(b.Units) > 0, fRef: b.Ref != "",
		fFirst: b.First, fDispatcherKind: b.DispatcherKind != "", fBatches: len(b.Batches) > 0,
	} {
		if on {
			set |= f
		}
	}
	return set
}

// Validate returns ErrInvalid, naming the field, when Purpose is not valid;
// when a field is set for a purpose that does not use it; when PlanVersion is
// negative; when EndedArchitect, Origin or DispatcherKind is set and not
// valid; when Start fails BranchStart.Validate; or when a carried item is not
// valid or is of a kind the purpose's role does not take.
func (b SessionBrief) Validate() error {
	i, ok := b.Purpose.row()
	if !ok {
		return invalid("purpose %q", b.Purpose)
	}
	if extra := b.fieldsSet() &^ purposeTable[i].fields; extra != 0 {
		for bit, name := range briefFieldNames {
			if extra&(1<<bit) != 0 {
				return invalid("field %s is set for purpose %s", name, b.Purpose)
			}
		}
	}
	switch {
	case b.PlanVersion < 0:
		return invalid("plan version %d", b.PlanVersion)
	case b.EndedArchitect != "" && !b.EndedArchitect.Valid():
		return invalid("ended architect mode %q", b.EndedArchitect)
	case b.Origin != "" && !b.Origin.Valid():
		return invalid("origin %q", b.Origin)
	case b.DispatcherKind != "" && !b.DispatcherKind.Valid():
		return invalid("dispatcher kind %q", b.DispatcherKind)
	}
	if b.Start != nil {
		if err := b.Start.Validate(); err != nil {
			return err
		}
	}
	for j, c := range b.Carried {
		if err := c.validate(purposeTable[i].role); err != nil {
			return invalid("carried %d: %v", j, err)
		}
	}
	return nil
}

// EncodeSessionBrief returns the payload of a start action for b, or
// ErrInvalid when b is not valid.
func EncodeSessionBrief(b SessionBrief) (json.RawMessage, error) {
	if err := b.Validate(); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(b)
	if err != nil {
		return nil, invalid("encode session brief: %v", err)
	}
	return raw, nil
}

// DecodeSessionBrief returns the brief in the payload of a. It returns
// ErrInvalid for a kind that starts no session, a payload that does not
// decode or is not valid, and a purpose that another kind starts.
func DecodeSessionBrief(a Action) (SessionBrief, error) {
	var b SessionBrief
	if !a.Kind.Props().StartsSession {
		return b, invalid("action %s starts no session", a.Kind)
	}
	if err := json.Unmarshal(a.Payload, &b); err != nil {
		return SessionBrief{}, invalid("payload of action %s: %v", a.Kind, err)
	}
	if err := b.Validate(); err != nil {
		return SessionBrief{}, err
	}
	if want := b.Purpose.StartKind(); want != a.Kind {
		return SessionBrief{}, invalid("purpose %s is started by %s, not %s", b.Purpose, want, a.Kind)
	}
	return b, nil
}

// SessionStarted is the data of a done start action: the session and run it
// began and what the handler echoes from the brief, because the action result
// carries only the action's reference.
type SessionStarted struct {
	Session     ids.SessionID
	Run         ids.RunID
	Purpose     RunPurpose
	PlanVersion int
	Carried     []CarriedItem
	// Start is a work branch start the resume moved to, nil otherwise.
	Start *BranchStart
	// StartCommit is the commit a start on the target branch resolved to.
	StartCommit port.Commit
	// CheckoutCommit is the commit the shared checkout was moved to.
	CheckoutCommit port.Commit
	// Fetched says the handler fetched the target branch.
	Fetched bool
	// Withheld are the names of the credentials the current plan names that
	// no grant in force carried, so the engineer's run did not get them;
	// names, never values, set only for a purpose whose role is engineer.
	Withheld []string
}

// CredentialsMissing is the data of a start that did not happen because
// credentials could not be obtained: their names, never their values. A
// check-credentials action's payload and data have its shape too.
type CredentialsMissing struct {
	Names []string `json:"names"`
}

// EncodeCredentialsMissing returns the data of a credentials-missing start
// naming names, or ErrInvalid when there is no name, or a name is empty or
// repeated.
func EncodeCredentialsMissing(names []string) (json.RawMessage, error) {
	if len(names) == 0 {
		return nil, invalid("no missing credential named")
	}
	if err := validNames("missing credential", names); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(CredentialsMissing{Names: names})
	if err != nil {
		return nil, invalid("encode credentials missing: %v", err)
	}
	return raw, nil
}

// DecodeCredentialsMissing returns the names in the Data of o, or ErrInvalid
// when o's status is not StatusCredentialsMissing, or its Data does not
// decode or names no credential, an empty one or one twice.
func DecodeCredentialsMissing(o ActionOutcome) (CredentialsMissing, error) {
	if o.Status != StatusCredentialsMissing {
		return CredentialsMissing{}, invalid("status %s has no missing credentials", o.Status)
	}
	var c CredentialsMissing
	if err := json.Unmarshal(o.Data, &c); err != nil {
		return CredentialsMissing{}, invalid("credentials missing data: %v", err)
	}
	if len(c.Names) == 0 {
		return CredentialsMissing{}, invalid("no missing credential named")
	}
	if err := validNames("missing credential", c.Names); err != nil {
		return CredentialsMissing{}, err
	}
	return c, nil
}

// validNames returns ErrInvalid when a name of what is empty or repeated; the
// error gives positions, not names.
func validNames(what string, names []string) error {
	for j, n := range names {
		switch {
		case n == "":
			return invalid("%s %d has no name", what, j)
		case slices.Contains(names[:j], n):
			return invalid("%s %d repeats an earlier name", what, j)
		}
	}
	return nil
}

// EncodeSessionStarted returns the data of a done start for s, or ErrInvalid
// when s names no session or run, its purpose is not valid, or Withheld is
// set for a purpose whose role is not engineer or holds an empty or repeated
// name.
func EncodeSessionStarted(s SessionStarted) (json.RawMessage, error) {
	if err := s.validate(); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(s)
	if err != nil {
		return nil, invalid("encode session started: %v", err)
	}
	return raw, nil
}

// DecodeSessionStarted returns the start result in o's Data, or ErrInvalid
// when it is empty, does not decode or is not valid.
func DecodeSessionStarted(o ActionOutcome) (SessionStarted, error) {
	var s SessionStarted
	if err := json.Unmarshal(o.Data, &s); err != nil {
		return SessionStarted{}, invalid("session started data: %v", err)
	}
	if err := s.validate(); err != nil {
		return SessionStarted{}, err
	}
	return s, nil
}

func (s SessionStarted) validate() error {
	switch {
	case s.Session == "":
		return invalid("session missing")
	case s.Run == "":
		return invalid("run missing")
	case !s.Purpose.Valid():
		return invalid("purpose %q", s.Purpose)
	case s.PlanVersion < 0:
		return invalid("plan version %d", s.PlanVersion)
	}
	for j, c := range s.Carried {
		if err := c.validate(s.Purpose.Role()); err != nil {
			return invalid("carried %d: %v", j, err)
		}
	}
	if len(s.Withheld) > 0 && s.Purpose.Role() != port.SessionKindEngineer {
		return invalid("withheld credentials for a %s session", s.Purpose.Role())
	}
	return validNames("withheld credential", s.Withheld)
}
