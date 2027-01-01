package intake_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/gin-gonic/gin"
	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/intake"
)

var assembleOptions = intake.Options{GlobalLimit: 3}

// assembleDoubles are the doubles behind the Deps newAssembleDoubles returns.
type assembleDoubles struct {
	h       *gorm.DB
	discard *convFlow
	agent   *dispatchFakeAgent
	tells   *intake.TellReplyFlow
	feed    *intake.ControlFeed
	flow    *intake.ControlFlow
	caller  intake.Caller
	// holdReplies, while true, holds every Replies call of tells until
	// release is closed.
	holdReplies atomic.Bool
	release     chan struct{}
}

// newAssembleDoubles opens intake's tables on one connection, whose wait a
// synctest bubble counts as blocked, and returns Deps with a double for every
// port. Tenant A is active, tenant B deleted; the caller is an assistant run
// of tenant A.
func newAssembleDoubles(t *testing.T) (*assembleDoubles, intake.Deps) {
	t.Helper()
	h := openIntakeDB(t)
	pool, err := h.DB()
	if err != nil {
		t.Fatalf("connection pool: %v", err)
	}
	pool.SetMaxOpenConns(1)
	x := &assembleDoubles{
		h: h, discard: &convFlow{}, agent: &dispatchFakeAgent{}, tells: &intake.TellReplyFlow{}, feed: &intake.ControlFeed{},
		flow:    intake.NewControlFlow(intake.ControlReply{Outcome: intake.ControlApplied}, ids.New[ids.ProjectID](), "git@example.com:p.git"),
		caller:  controlCaller(tenantA, ids.New[ids.ConversationID]()),
		release: make(chan struct{}),
	}
	x.tells.OnReplies = func() {
		if x.holdReplies.Load() {
			<-x.release
		}
	}
	return x, intake.Deps{
		DB:    h,
		Clock: clocktest.New(dispatchNow),
		TenantRoster: &dispatchFakeRoster{T: t, Tenants: []tenant.Tenant{
			controlTenant(tenantA, tenant.StatusActive), controlTenant(tenantB, tenant.StatusDeleted),
		}},
		RegisteredProjects:     &convProjects{},
		DiscardFlow:            x.discard,
		AssistantRuns:          x.agent,
		AssistantFlow:          &dispatchFakeFlow{Default: intake.AssistantPolicy{Limit: 3}},
		LiveOutputs:            newLiveFake(),
		CallerSource:           guardSource{caller: x.caller},
		DigestLedger:           newDigestFakeLedger(),
		DigestAnomalies:        newDigestFakeAnomalies(),
		DigestControls:         newDigestFakeControls(),
		TellFlow:               x.tells,
		FlowControls:           x.flow,
		FlowItemControls:       struct{ intake.FlowItemControls }{},
		ReconcileControls:      struct{ intake.ReconcileControls }{},
		ControlResultFeed:      x.feed,
		QueryCommandOutputs:    struct{ intake.QueryCommandOutputs }{},
		QueryRunOutputs:        struct{ intake.QueryRunOutputs }{},
		QueryProjectFiles:      struct{ intake.QueryProjectFiles }{},
		ServiceLog:             struct{ intake.ServiceLog }{},
		QueryLedgerOverview:    struct{ intake.QueryLedgerOverview }{},
		QueryReconcileOverview: struct{ intake.QueryReconcileOverview }{},
		QueryFlowOverview:      struct{ intake.QueryFlowOverview }{},
	}
}

func assemble(t *testing.T, d intake.Deps, kinds ...querykind.Kind) *intake.Assembly {
	t.Helper()
	d.Kinds = kinds
	a, err := intake.Assemble(assembleOptions, d)
	if err != nil {
		t.Fatalf("assemble: %v", err)
	}
	return a
}

// startAssembly starts a with a context whose logger writes to logs, stops
// it at cleanup and returns the context.
func startAssembly(t *testing.T, a *intake.Assembly, logs *dispatchLogs) context.Context {
	t.Helper()
	ctx := log.WithLogger(context.Background(), slog.New(slog.NewJSONHandler(logs, nil)))
	if err := a.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() {
		if err := a.Stop(ctx); err != nil {
			t.Errorf("stop: %v", err)
		}
	})
	return ctx
}

// assembleSay says text under key in conv, which is created first when
// empty, and returns conv.
func assembleSay(t *testing.T, ctx context.Context, a *intake.Assembly, conv ids.ConversationID, key ids.IdempotencyKey, text string) ids.ConversationID {
	t.Helper()
	if conv == "" {
		var err error
		if conv, err = a.Conversations().Create(ctx, intake.CreateRequest{Key: "create-" + key}); err != nil {
			t.Fatalf("create: %v", err)
		}
	}
	if _, err := a.Conversations().Say(ctx, intake.SayRequest{Conversation: conv, Key: key, Text: text}); err != nil {
		t.Fatalf("say: %v", err)
	}
	return conv
}

func assembleAnswers(t *testing.T, ctx context.Context, h *gorm.DB, conv ids.ConversationID) int64 {
	t.Helper()
	var n int64
	if err := h.WithContext(ctx).Model(&intake.EntryRow{}).
		Where("conversation_id = ? AND kind = ?", string(conv), string(intake.EntryAnswer)).Count(&n).Error; err != nil {
		t.Fatalf("count answers of %s: %v", conv, err)
	}
	return n
}

// assembleKind is a kind that lists nothing, of the module its name starts
// with.
type assembleKind string

func (k assembleKind) Descriptor() querykind.Descriptor {
	module, _, _ := strings.Cut(string(k), ".")
	return querykind.Descriptor{Name: string(k), Module: module, Description: "A kind of another module."}
}

func (assembleKind) List(context.Context, *gorm.DB, querykind.ListRequest) (querykind.Page, error) {
	return querykind.Page{}, nil
}

func (assembleKind) Get(context.Context, *gorm.DB, string) (querykind.Record, error) {
	return nil, querykind.ErrNotFound
}

// TestAssembleReportsEveryMissingDependency checks that a missing dependency
// or an invalid limit is named, alone and in one error with every other,
// without a panic.
func TestAssembleReportsEveryMissingDependency(t *testing.T) {
	_, full := newAssembleDoubles(t)
	var required []string
	typ := reflect.TypeFor[intake.Deps]()
	for i := range typ.NumField() {
		if name := typ.Field(i).Name; name != "Log" && name != "Kinds" {
			required = append(required, name)
		}
	}
	for _, name := range required {
		d := full
		reflect.ValueOf(&d).Elem().FieldByName(name).SetZero()
		if _, err := intake.Assemble(assembleOptions, d); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("without %s: %v, want an error naming it", name, err)
		}
	}
	_, err := intake.Assemble(intake.Options{}, intake.Deps{})
	for _, name := range append(required, "GlobalLimit") {
		if err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("with nothing: %v, want an error naming %s", err, name)
		}
	}
}

// TestAssembleRefusesTransactionHandle checks that a transaction is refused
// as the database handle.
func TestAssembleRefusesTransactionHandle(t *testing.T) {
	_, d := newAssembleDoubles(t)
	commit(t, inTenant(t, tenantA), d.DB, func(tx *gorm.DB) error {
		d.DB = tx
		if _, err := intake.Assemble(assembleOptions, d); !errors.Is(err, dbtx.ErrInTransaction) {
			t.Errorf("err = %v, want dbtx.ErrInTransaction", err)
		}
		return nil
	})
}

// TestAssembleRefusesDuplicateKinds checks that a passed kind named like one
// of intake's own fails the assembly with an error naming it.
func TestAssembleRefusesDuplicateKinds(t *testing.T) {
	_, d := newAssembleDoubles(t)
	d.Kinds = []querykind.Kind{assembleKind("intake.runs")}
	if _, err := intake.Assemble(assembleOptions, d); err == nil || !strings.Contains(err.Error(), `"intake.runs"`) {
		t.Errorf("err = %v, want one naming intake.runs", err)
	}
}

// TestAssembleToolsAndKinds checks the tools, their operations and the kinds
// of an assembly.
func TestAssembleToolsAndKinds(t *testing.T) {
	_, d := newAssembleDoubles(t)
	a := assemble(t, d, assembleKind("other.things"))
	tools, ops := a.Tools(), a.Operations()
	if len(tools) != 32 || len(ops) != len(tools) {
		t.Fatalf("%d tools and %d operations, want 32 of each", len(tools), len(ops))
	}
	groups, routes := map[string]int{}, map[string]bool{}
	for i, tl := range tools {
		if i > 0 && tools[i-1].ID >= tl.ID {
			t.Errorf("tool %q follows %q", tl.ID, tools[i-1].ID)
		}
		group, _, _ := strings.Cut(tl.ID, "_")
		groups[group]++
		op := ops[i].Descriptor()
		if op.ID != tl.ID || op.Method != tl.Method || op.Path != tl.Path || tl.Handler == nil {
			t.Errorf("tool %s %s %s, operation %s %s %s", tl.ID, tl.Method, tl.Path, op.ID, op.Method, op.Path)
		}
		if op.Tool == nil || !slices.Equal(op.Tool.Servers, []string{intake.MCPServerName}) {
			t.Errorf("%s is exported as %+v, want to %q only", tl.ID, op.Tool, intake.MCPServerName)
		}
		if route := tl.Method + " " + tl.Path; routes[route] {
			t.Errorf("route %s repeats", route)
		} else {
			routes[route] = true
		}
	}
	if want := map[string]int{"query": 5, "session": 1, "control": 26}; !maps.Equal(groups, want) {
		t.Errorf("tools by group %v, want %v", groups, want)
	}
	var names []string
	for _, k := range a.Kinds() {
		names = append(names, k.Descriptor().Name)
	}
	want := []string{
		"intake.conversations", "intake.entries", "intake.positions", "intake.project_files", "intake.runs",
		"intake.tells", "other.things",
	}
	if !slices.Equal(names, want) {
		t.Errorf("kinds %q, want %q", names, want)
	}
}

// TestIntakeKindsCoverIntakeTables checks that intake's own kinds cover every
// table its migrations create and claim no other.
func TestIntakeKindsCoverIntakeTables(t *testing.T) {
	x, d := newAssembleDoubles(t)
	var tables []string
	if err := x.h.Raw("SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'intake!_%' ESCAPE '!'").
		Scan(&tables).Error; err != nil || len(tables) == 0 {
		t.Fatalf("intake's tables %q: %v", tables, err)
	}
	if err := querykind.Coverage(tables, assemble(t, d).Kinds()); err != nil {
		t.Error(err)
	}
}

// TestAssembleStartFollowsEveryTenant checks that Start hands the discarding
// conversations of every tenant that is not deleted to flow once, logging a
// failure, follows the replies and control results of those tenants, and
// leaves dispatching to StartDispatch.
func TestAssembleStartFollowsEveryTenant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x, d := newAssembleDoubles(t)
		a := assemble(t, d)
		ctxA := inTenant(t, tenantA)
		discarding := intake.ConversationRow{SessionID: "session-0", DiscardKey: "discard-1", DiscardRequestedAt: convPtr(born)}
		gone := ids.ConversationID(convSeed(t, ctxA, x.h, discarding).ID)
		convSeed(t, inTenant(t, tenantB), x.h, discarding)
		x.discard.failOn(gone, errors.New("flow is away"))
		conv := assembleSay(t, ctxA, a, "", "say-1", "hello")
		pending := controlResultsEntry(t, ctxA, x.h, conv, "k1", intake.ControlPending)
		intake.AddControlResults(x.feed, tenantA, controlResult(conv, "k1", intake.ControlApplied, ""))
		x.feed.Bump()
		x.tells.QueueReply(intake.TellReply{ID: "reply-1", Key: ids.IdempotencyKey(string(conv) + ":t1"), Session: "session-9", Text: "answer"})

		logs := &dispatchLogs{}
		ctx := startAssembly(t, a, logs)
		synctest.Wait()
		if calls := x.discard.recorded(); len(calls) != 1 || calls[0].Tenant != tenantA || calls[0].Conv != gone {
			t.Errorf("discards = %+v, want one of %s in %s", calls, gone, tenantA)
		}
		if recs := logs.Records(slog.LevelWarn, intake.ResumeFailedMessage); len(recs) != 1 {
			t.Errorf("warnings about the hand-over: %q\nlog:\n%s", recs, logs)
		}
		if row := storedRow(t, ctxA, x.h, conv, pending); row.Outcome != string(intake.ControlApplied) || !row.Settled {
			t.Errorf("control entry = %+v, want settled as applied", row)
		}
		if n := assembleAnswers(t, ctxA, x.h, conv); n != 1 {
			t.Errorf("answers = %d, want 1", n)
		}
		if calls := x.agent.Calls(); len(calls) != 0 {
			t.Errorf("agent calls before StartDispatch: %+v", calls)
		}

		if err := a.StartDispatch(ctx); err != nil {
			t.Fatalf("start dispatch: %v", err)
		}
		synctest.Wait()
		if starts := x.agent.Ops("start"); len(starts) != 1 || starts[0].Conversation != conv {
			t.Errorf("starts = %+v, want one for %s", starts, conv)
		}
	})
}

// TestAssembleStartLogsResumeFailureClass checks that a failed hand-over at
// Start is logged with the class of its error and none of its text, which
// may hold a host path or a driver's message.
func TestAssembleStartLogsResumeFailureClass(t *testing.T) {
	path := &fs.PathError{Op: "open", Path: "/home/u/secret/flow.db", Err: fs.ErrPermission}
	for _, tc := range []struct {
		cause error
		class string
	}{
		{fmt.Errorf("flow: database is locked: %w", path), "failed"},
		{fmt.Errorf("flow: database is locked: %w: %w", context.Canceled, path), "canceled"},
		{fmt.Errorf("flow: database is locked: %w: %w", context.DeadlineExceeded, path), "deadline exceeded"},
	} {
		t.Run(tc.class, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				x, d := newAssembleDoubles(t)
				a := assemble(t, d)
				ctxA := inTenant(t, tenantA)
				row := convSeed(t, ctxA, x.h, intake.ConversationRow{
					SessionID: "session-0", DiscardKey: "discard-1", DiscardRequestedAt: convPtr(born),
				})
				x.discard.failOn(ids.ConversationID(row.ID), tc.cause)
				logs := &dispatchLogs{}
				startAssembly(t, a, logs)
				synctest.Wait()
				if recs := logs.Records(slog.LevelWarn, intake.ResumeFailedMessage, `"error":"`+tc.class+`"`); len(recs) != 1 {
					t.Errorf("warnings of class %q: %q\nlog:\n%s", tc.class, recs, logs)
				}
				for _, leak := range []string{"/home/u/secret", "database is locked", "permission denied"} {
					if strings.Contains(logs.String(), leak) {
						t.Errorf("log shows %q:\n%s", leak, logs)
					}
				}
			})
		})
	}
}

// TestAssembleStopEndsEverything checks that Stop ends the readers, the
// dispatcher and the live-reply service, that it may come before Start and
// more than once, and that a wait its context cuts short is an error
// wrapping the context's.
func TestAssembleStopEndsEverything(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x, d := newAssembleDoubles(t)
		ctx := log.WithLogger(context.Background(), slog.New(slog.NewJSONHandler(&dispatchLogs{}, nil)))
		idle := assemble(t, d)
		if err := idle.StartDispatch(ctx); err == nil {
			t.Error("StartDispatch before Start succeeded")
		}
		for range 2 {
			if err := idle.Stop(ctx); err != nil {
				t.Errorf("stop before start: %v", err)
			}
		}
		if err := idle.Start(ctx); err == nil {
			t.Error("Start after Stop succeeded")
		}
		if err := intake.DispatchStart(ctx, intake.AssembleDispatcher(idle)); err == nil {
			t.Error("the dispatcher of a stopped assembly started")
		}

		a := assemble(t, d)
		ctxA := inTenant(t, tenantA)
		conv := assembleSay(t, ctxA, a, "", "say-1", "hello")
		if err := a.Start(ctx); err != nil {
			t.Fatalf("start: %v", err)
		}
		if err := a.StartDispatch(ctx); err != nil {
			t.Fatalf("start dispatch: %v", err)
		}
		if err := a.StartDispatch(ctx); err == nil {
			t.Error("a second StartDispatch succeeded")
		}
		synctest.Wait()
		calls := len(x.agent.Calls())
		x.holdReplies.Store(true)
		x.tells.QueueReply(intake.TellReply{ID: "reply-0", Key: "nobody:t0", Text: "held"})
		synctest.Wait()
		expired, cancel := context.WithCancel(ctx)
		cancel()
		if err := a.Stop(expired); !errors.Is(err, context.Canceled) {
			t.Errorf("stop with an expired context: %v, want an error wrapping context.Canceled", err)
		}
		close(x.release)
		if err := a.Stop(ctx); err != nil {
			t.Errorf("second stop: %v", err)
		}
		live, _, _ := intake.AssembleLive(a)
		if _, done, ok := intake.LiveFollower(live, tenantA, conv); !ok {
			t.Errorf("no live reply of %s was followed", conv)
		} else {
			select {
			case <-done:
			default:
				t.Error("following the live reply did not end")
			}
		}

		pending := controlResultsEntry(t, ctxA, x.h, conv, "k1", intake.ControlPending)
		intake.AddControlResults(x.feed, tenantA, controlResult(conv, "k1", intake.ControlApplied, ""))
		x.feed.Bump()
		x.tells.QueueReply(intake.TellReply{ID: "reply-1", Key: ids.IdempotencyKey(string(conv) + ":t1"), Text: "answer"})
		assembleSay(t, ctxA, a, conv, "say-2", "again")
		synctest.Wait()
		if row := storedRow(t, ctxA, x.h, conv, pending); row.Settled {
			t.Errorf("control entry = %+v after Stop, want pending", row)
		}
		if n := assembleAnswers(t, ctxA, x.h, conv); n != 0 {
			t.Errorf("answers after Stop = %d, want 0", n)
		}
		if n := len(x.agent.Calls()); n != calls {
			t.Errorf("agent calls = %d after Stop, want %d", n, calls)
		}
	})
}

// TestAssembleSharesOneLiveReplies checks that the conversation service and
// the dispatcher use the live-reply service the assembly stops.
func TestAssembleSharesOneLiveReplies(t *testing.T) {
	_, d := newAssembleDoubles(t)
	own, conv, dispatch := intake.AssembleLive(assemble(t, d))
	if own == nil || conv != any(own) || dispatch != any(own) {
		t.Errorf("live replies: assembly %p, conversations %v, dispatcher %v; want one", own, conv, dispatch)
	}
}

// TestAssembleWiresRunWordsIntoControls checks that a control tool records
// and forwards the user words the calling run received.
func TestAssembleWiresRunWordsIntoControls(t *testing.T) {
	x, d := newAssembleDoubles(t)
	a := assemble(t, d)
	ctx := inTenant(t, tenantA)
	conv := x.caller.Conversation
	convSeed(t, ctx, x.h, intake.ConversationRow{ID: string(conv)})
	said := words(conv, "please register /srv/p", "w1")
	said.Run = x.caller.Run
	appendIn(t, ctx, x.h, said)

	tools := a.Tools()
	i := slices.IndexFunc(tools, func(tl intake.Tool) bool { return tl.ID == "control_register_project" })
	if i < 0 {
		t.Fatal("no tool control_register_project")
	}
	gin.SetMode(gin.TestMode)
	router := gin.New()
	router.Handle(tools[i].Method, tools[i].Path, tools[i].Handler)
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(ctx, tools[i].Method, tools[i].Path, strings.NewReader(`{"key":"k1","directory":"/srv/p"}`))
	req.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	if calls := intake.ControlFlowCalls(x.flow); len(calls) != 1 || calls[0].Origin.Words != said.Text {
		t.Errorf("flow calls = %+v, want one with the words %q", calls, said.Text)
	}
	if rows := controlRows(t, ctx, x.h, conv); len(rows) != 1 || rows[0].Words != said.Text {
		t.Errorf("control entries = %+v, want one with the words %q", rows, said.Text)
	}
}

// TestControlValuesMatchTools checks that ControlValues returns copies of the
// values the control tools accept.
func TestControlValuesMatchTools(t *testing.T) {
	priorities, untils, blocks := intake.ControlValues()
	for _, tc := range []struct{ got, tools []string }{
		{priorities, intake.ControlPriorities}, {untils, intake.ControlUntils}, {blocks, intake.ControlBlocks},
	} {
		if !slices.Equal(tc.got, tc.tools) {
			t.Errorf("ControlValues gives %q, the tools accept %q", tc.got, tc.tools)
		}
		tc.got[0] = "changed"
		if slices.Contains(tc.tools, "changed") {
			t.Errorf("changing %q changed what the tools accept", tc.got)
		}
	}
}
