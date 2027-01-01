package service_test

import (
	"context"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/inputs"
	"github.com/wangzw/deepflow/internal/flow/internal/records"
	"github.com/wangzw/deepflow/internal/flow/internal/service"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storetest"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
)

const (
	conversation ids.ConversationID = "00000000-0000-0000-0000-000000000001"
	registered   ids.ProjectID      = "00000000-0000-0000-0000-0000000000a1"

	sessionA    ids.SessionID = "00000000-0000-0000-0000-0000000000b1"
	sessionEng  ids.SessionID = "00000000-0000-0000-0000-0000000000b2"
	sessionArc  ids.SessionID = "00000000-0000-0000-0000-0000000000b3"
	sessionTri  ids.SessionID = "00000000-0000-0000-0000-0000000000b4"
	sessionDis  ids.SessionID = "00000000-0000-0000-0000-0000000000b5"
	sessionAss  ids.SessionID = "00000000-0000-0000-0000-0000000000b6"
	sessionGone ids.SessionID = "00000000-0000-0000-0000-0000000000b7"
)

func at(n int) time.Time { return time.Unix(1_700_000_000+int64(n)*60, 0).UTC() }

type noWaker struct{}

func (noWaker) Wake(context.Context, ids.ProjectID) {}

type noRegistrar struct{}

func (noRegistrar) Register(context.Context, flow.RegisterProject, service.RecordFunc) error {
	return nil
}

// rig is a service over the real store on in-memory SQLite, with the doubles
// of the ports.
type rig struct {
	t       *testing.T
	db      *gorm.DB
	s       *store.Store
	seq     changeseq.Seq
	agent   *porttest.Agent
	journal *inputs.Journal
	svc     *service.Service
	writer  *records.Writer
	ctx     context.Context
}

func open(t *testing.T) rig {
	t.Helper()
	db := storetest.Open(t)
	seq := changeseq.New()
	s, err := store.New(store.Config{DB: db, Seq: seq})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	journal, err := inputs.NewJournal(s, noWaker{})
	if err != nil {
		t.Fatalf("NewJournal: %v", err)
	}
	agent := &porttest.Agent{}
	r := rig{
		t: t, db: db, s: s, seq: seq, agent: agent, journal: journal, writer: records.NewWriter(s),
		ctx: tenanttest.Enter(t, t.Context(), "tenant-one"),
	}
	r.svc = r.serviceOver(s)
	return r
}

// serviceOver returns a service that reads through repo, which wraps r.s.
func (r rig) serviceOver(repo store.Repository) *service.Service {
	r.t.Helper()
	svc, err := service.New(service.Config{
		DB: r.db, Store: repo, Changes: repo, Journal: r.journal, Ledger: &porttest.Ledger{}, Agent: r.agent,
		Clock: clock.Real(), Registrar: noRegistrar{},
	})
	if err != nil {
		r.t.Fatalf("service.New: %v", err)
	}
	return svc
}

func (r rig) tx(fn func(ctx context.Context, tx *gorm.DB) error) error {
	return r.s.Transact(r.ctx, fn)
}

// addControl stores a pending control result of c at at(1), as a call does,
// and records it.
func (r rig) addControl(id ids.IdempotencyKey, c flow.Control) ids.IdempotencyKey {
	r.t.Helper()
	raw, err := flow.EncodeControl(c)
	if err != nil {
		r.t.Fatalf("EncodeControl: %v", err)
	}
	if err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
		if _, _, err := r.s.AddControlResult(ctx, tx, store.ControlResult{
			ID: id, Project: registered, Conversation: conversation, Words: "words of " + string(id), Kind: string(c.Kind()),
			Request: raw, Step: records.StepRecorded, Outcome: string(flow.OutcomePending), CreatedAt: at(1), UpdatedAt: at(1),
		}); err != nil {
			return err
		}
		_, err := records.RecordControl(ctx, tx, r.s, id, at(1))
		return err
	}); err != nil {
		r.t.Fatalf("add control %s: %v", id, err)
	}
	return id
}

// result writes reply as the result of the control id at at(n), the way a
// rule does.
func (r rig) result(id ids.IdempotencyKey, reply flow.ControlReply, n int) {
	r.t.Helper()
	if err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
		return r.writer.Write(ctx, tx, registered, core.ControlResultWrite{Control: id, Reply: reply}, at(n))
	}); err != nil {
		r.t.Fatalf("write result of %s: %v", id, err)
	}
}

func submit(statement string) flow.Control {
	return flow.SubmitRequirement{Project: registered, Statement: statement}
}

// sessions scripts the agent's sessions.
func (r rig) sessions(infos ...port.SessionInfo) {
	r.agent.SessionFunc = func(_ context.Context, _ *gorm.DB, id ids.SessionID) (port.SessionInfo, error) {
		for _, i := range infos {
			if i.ID == id {
				return i, nil
			}
		}
		return port.SessionInfo{}, port.ErrUnknownSession
	}
}

// reply adds a delivery of the tell id to session with a reply.
func (r rig) reply(id ids.IdempotencyKey, session ids.SessionID, by, text string, n int) {
	r.t.Helper()
	if err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
		_, err := r.s.PutDelivery(ctx, tx, store.Delivery{
			Project: registered, Kind: string(core.DeliveryWords), Ref: string(id), Session: session, Status: "delivered",
			Reply: &store.Reply{Text: text, By: by, At: at(n)}, CreatedAt: at(1), UpdatedAt: at(n),
		})
		return err
	}); err != nil {
		r.t.Fatalf("add reply to %s: %v", id, err)
	}
}

func newSeq() changeseq.Seq { return changeseq.New() }

func pendingResult(id ids.IdempotencyKey) store.ControlResult {
	raw, err := flow.EncodeControl(submit("s"))
	if err != nil {
		panic(err)
	}
	return store.ControlResult{
		ID: id, Project: registered, Conversation: conversation, Kind: string(flow.ControlSubmitRequirement), Request: raw,
		Step: records.StepRecorded, Outcome: string(flow.OutcomePending), CreatedAt: at(1), UpdatedAt: at(1),
	}
}
