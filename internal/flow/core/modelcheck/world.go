package modelcheck

import (
	"fmt"
	"reflect"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// LedgerModel is the ledger of the model world, the seam an abstract ledger
// implements: it derives the ledger's values from the events its writes
// record, as the ledger does (design-ledger "从事件推导状态").
type LedgerModel interface {
	// Seed loads the ledger values of the units and tasks of s as the state
	// the model starts from. It returns an error for a value it cannot
	// derive from events of its own.
	Seed(s *core.Snapshot) error
	// Apply performs w at now, as port.LedgerWriter.Write does, and returns
	// its result and the changes it appended, in order (design-ledger
	// "账的变化"). After an error the model is unchanged.
	Apply(w port.LedgerWrite, now time.Time) (port.WriteResult, []port.LedgerChange, error)
	// Fill sets the ledger values in s: the Ledger of each unit and task the
	// model holds, adding a view for one s lacks, and the Tasks of each
	// report s holds.
	Fill(s *core.Snapshot) error
	// Clone returns a copy that shares no mutable state with the model.
	Clone() LedgerModel
	// AppendKey appends to buf the canonical key of the model's state.
	AppendKey(buf []byte) []byte
}

// World is one configuration of the model: the snapshot the stages read and
// everything else that decides what can happen next (design-flow
// "算法保持的性质和验证").
type World struct {
	// Snapshot is the project's state as the stages read it.
	Snapshot *core.Snapshot
	// Ledger is the ledger the world writes through; the snapshot's ledger
	// values are filled from it.
	Ledger LedgerModel
	// Actions are the actions recorded, in the order recorded. Finished ones
	// stay, so recording a key again records nothing.
	Actions []ActionRecord
	// Sessions are the sessions started, by identifier. A scenario that
	// starts with a session running lists it.
	Sessions map[ids.SessionID]Session
	// Runs are the runs in progress, by session. The snapshot shows a run
	// as running on its session's object from when it begins until its
	// result is processed; a scenario that starts with a run shows it in
	// both.
	Runs map[Session]ids.RunID
	// Pending are the inputs that may be processed next, in any order.
	Pending []core.Input
	// Changes, TrainEvents and External are the ledger's changes, train's
	// events and the external changes not yet processed; each is processed
	// in order.
	Changes     []port.LedgerChange
	TrainEvents []port.TrainEvent
	External    []port.ExternalChange
	// Timers is the timer table by key (design-flow "核心数据结构", row
	// 定时表).
	Timers map[string]core.TimerWrite
	// Budgets is how many more events of each budget class may happen.
	Budgets map[string]int
	// Env is each source's own state, by source name, canonically encoded.
	Env map[string]string
	// Numbers are the largest numbers flow's store has given in the
	// project's numbering scopes; an entry a write adds takes the next one.
	Numbers Numbers
	// Agent is agent's record of the sessions and runs the world began or
	// started from; the snapshot's Sessions and Runs are filled from it
	// after every change.
	Agent Agent
	// Records are flow's records the snapshot does not carry.
	Records Records
}

// Numbers are the largest numbers flow's store has given in each numbering
// scope of one project (design-flow "核心数据结构"). The architect's queue
// entries, the mailbox entries and the things for the engineer share one
// scope, as the store numbers them in one table; batches and dispatcher
// entries have one each. A scenario whose store holds larger numbers than
// its snapshot shows sets them after NewWorld.
type Numbers struct {
	QueueItems, Batches, DispatcherEntries int64
}

// ActionRecord is one action the world recorded (design-flow "核心数据结构",
// row 动作记录).
type ActionRecord struct {
	Action core.Action
	Phase  Phase
	// Status is the latest outcome's status, empty before the first.
	Status core.ActionStatus
	// Tries counts the outcomes recorded; the next one carries Tries+1.
	Tries int
	// Failures counts the failed executions, those that started nothing
	// included.
	Failures int
	// Counted counts the failures toward the retry limit.
	Counted int
	// NextTryAt is when the next execution may begin, zero for at once.
	NextTryAt time.Time
	// Begun says an execution under the current key has begun; a restart of
	// the service returns a begun action to PhaseRecorded and keeps it, and
	// so does a resend that ends before the downstream call.
	Begun bool
	// Resend says the execution under way resends one whose end is not
	// known; it is false outside PhaseBegun.
	Resend bool
}

// Phase is how far a recorded action has got.
type Phase string

// The phases: waiting for its next execution, or for none once its latest
// outcome ended automatic execution (done, not executed, at the retry
// limit); executing, with no outcome yet; finished, so it no longer counts
// as unfinished.
const (
	PhaseRecorded Phase = "recorded"
	PhaseBegun    Phase = "begun"
	PhaseFinished Phase = "finished"
)

// Role is the role of a session the engine manages (design-flow
// "启动、恢复和结束会话").
type Role string

// The roles.
const (
	RoleEngineer   Role = "engineer"
	RoleReview     Role = "review"
	RoleArchitect  Role = "architect"
	RoleDispatcher Role = "dispatcher"
	RoleTriage     Role = "triage"
)

// Session names a session by its role and the object it works on: the unit
// of an engineer or review session, the task of an architect, the project of
// a dispatcher, the report of a triage session.
type Session struct {
	Role   Role
	Object core.ObjectRef
}

// Records are flow's records the snapshot does not carry, kept beside it for
// the properties (design-flow "核心数据结构"). No stage reads them, so the
// world's key leaves them out, except which requirements are withdrawn: a
// task added from one of them later is withdrawing too; and except
// StallKeys and DeliveriesSince, which decide what later writes do to the
// project view.
type Records struct {
	Controls     map[ids.IdempotencyKey]flow.ControlReply
	Requirements map[ids.RequirementID]core.RequirementWrite
	Grants       map[flow.GrantID]core.GrantWrite
	Instructions map[flow.InstructionID]core.InstructionWrite
	// Stalls are the stall records by key: the kind, the object, then the
	// run, the dispatch-stop reason and a deferred input, when set.
	Stalls map[string]core.StallWrite
	// StallKeys are the keys of the open stall records in the order they
	// were written, the order of their views in the project view.
	StallKeys []string
	// Deliveries are the latest write of each delivery, the answer
	// included; the snapshot carries the delivery states of the units' and
	// the architects' sessions.
	Deliveries map[DeliveryRef]core.DeliveryWrite
	// DeliveriesSince are when the world first wrote each delivery, the time
	// the store orders deliveries by; a delivery the starting snapshot shows
	// has none, as it was written before.
	DeliveriesSince map[DeliveryRef]time.Time
}

// DeliveryRef names a delivery by its kind and reference.
type DeliveryRef struct {
	Kind core.DeliveryKind
	Ref  string
}

// NewWorld returns the world of s, holding a copy of s, with l seeded from
// s's ledger values, the numbers from the largest ones s shows, and agent's
// records and the stall records from s's sessions, runs and stall views
// (seedAgent, seedStalls).
func NewWorld(s *core.Snapshot, l LedgerModel) (*World, error) {
	w := &World{Snapshot: cloneOf(s), Ledger: l, Numbers: numbersOf(s)}
	if err := l.Seed(w.Snapshot); err != nil {
		return nil, fmt.Errorf("seeding the ledger: %w", err)
	}
	if err := w.seedAgent(); err != nil {
		return nil, err
	}
	if err := w.seedStalls(); err != nil {
		return nil, err
	}
	if err := w.Refresh(); err != nil {
		return nil, err
	}
	if err := w.sameSessions(s); err != nil {
		return nil, err
	}
	return w, nil
}

// numbersOf returns the largest number s shows in each numbering scope of
// its project.
func numbersOf(s *core.Snapshot) Numbers {
	var n Numbers
	for _, t := range s.Tasks {
		if t.Ledger.Project == s.Project {
			for _, e := range t.Queue {
				n.QueueItems = max(n.QueueItems, e.No)
			}
		}
	}
	for _, b := range s.ProjectView.Batches {
		n.Batches = max(n.Batches, b.No)
	}
	for _, e := range s.ProjectView.DispatcherQueue {
		n.DispatcherEntries = max(n.DispatcherEntries, e.No)
	}
	return n
}

// seedStalls takes the stall views of the snapshot as open stall records,
// each under the key of its kind, object and run.
func (w *World) seedStalls() error {
	for _, v := range w.Snapshot.ProjectView.Stalls {
		x := core.StallWrite{Kind: v.Kind, Object: v.Object, Run: v.Run}
		key := stallKey(x)
		if slices.Contains(w.Records.StallKeys, key) {
			return fmt.Errorf("two stall records of key %s", key)
		}
		put(&w.Records.Stalls, key, x)
		w.Records.StallKeys = append(w.Records.StallKeys, key)
	}
	return nil
}

// Clone returns a copy of w that shares no mutable state with it.
func (w *World) Clone() *World {
	c := &World{}
	dst, src := reflect.ValueOf(c).Elem(), reflect.ValueOf(w).Elem()
	for i := range src.NumField() {
		if src.Type().Field(i).Name != "Ledger" {
			deepCopy(dst.Field(i), src.Field(i))
		}
	}
	if w.Ledger != nil {
		c.Ledger = w.Ledger.Clone()
	}
	return c
}

// Refresh reads the ledger's values into the snapshot again, as the engine
// reads them again after registering an input (design-flow "处理一条输入"),
// marks the tasks of withdrawn requirements and fills the sessions and runs
// from agent's records (showSessions).
func (w *World) Refresh() error {
	if err := w.Ledger.Fill(w.Snapshot); err != nil {
		return fmt.Errorf("filling the snapshot from the ledger: %w", err)
	}
	for _, t := range w.Snapshot.Tasks {
		if r, ok := w.Records.Requirements[t.Ledger.Origin.Requirement]; ok && r.Withdrawn {
			t.RequirementWithdrawn = true
		}
	}
	w.showSessions()
	return nil
}

// cloneOf returns a copy of v that shares no pointer, slice or map with it.
func cloneOf[T any](v T) T {
	var c T
	deepCopy(reflect.ValueOf(&c).Elem(), reflect.ValueOf(&v).Elem())
	return c
}

// deepCopy sets dst, which is settable, to a copy of src that shares no
// pointer, slice or map with it. Unexported fields are copied as they are:
// the world's types hold none but time.Time's, which are immutable.
func deepCopy(dst, src reflect.Value) {
	switch src.Kind() {
	case reflect.Pointer:
		if src.IsNil() {
			dst.SetZero()
			return
		}
		p := reflect.New(src.Type().Elem())
		deepCopy(p.Elem(), src.Elem())
		dst.Set(p)
	case reflect.Interface:
		if src.IsNil() {
			dst.SetZero()
			return
		}
		e := reflect.New(src.Elem().Type()).Elem()
		deepCopy(e, src.Elem())
		dst.Set(e)
	case reflect.Slice:
		if src.IsNil() {
			dst.SetZero()
			return
		}
		s := reflect.MakeSlice(src.Type(), src.Len(), src.Len())
		for i := range src.Len() {
			deepCopy(s.Index(i), src.Index(i))
		}
		dst.Set(s)
	case reflect.Map:
		if src.IsNil() {
			dst.SetZero()
			return
		}
		m := reflect.MakeMapWithSize(src.Type(), src.Len())
		for it := src.MapRange(); it.Next(); {
			k, v := reflect.New(src.Type().Key()).Elem(), reflect.New(src.Type().Elem()).Elem()
			deepCopy(k, it.Key())
			deepCopy(v, it.Value())
			m.SetMapIndex(k, v)
		}
		dst.Set(m)
	case reflect.Struct:
		dst.Set(src)
		for i := range src.NumField() {
			if dst.Field(i).CanSet() {
				deepCopy(dst.Field(i), src.Field(i))
			}
		}
	case reflect.Array:
		for i := range src.Len() {
			deepCopy(dst.Index(i), src.Index(i))
		}
	default:
		dst.Set(src)
	}
}
