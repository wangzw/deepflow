package intake_test

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
)

const guardTool = "control_demo"

// guardSource is a CallerSource that returns a programmed caller or error.
type guardSource struct {
	caller intake.Caller
	err    error
}

func (s guardSource) CallerOf(context.Context) (intake.Caller, error) {
	if s.err != nil {
		return intake.Caller{}, s.err
	}
	return s.caller, nil
}

type guardRecord struct {
	Level slog.Level
	Msg   string
	Attrs map[string]string
}

type guardLogStore struct {
	mu      sync.Mutex
	records []guardRecord
}

func (s *guardLogStore) take() []guardRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.records
	s.records = nil
	return out
}

// guardRecorder is a slog handler that records every record with the
// attributes bound to its logger.
type guardRecorder struct {
	store *guardLogStore
	bound []slog.Attr
}

func (guardRecorder) Enabled(context.Context, slog.Level) bool { return true }

func (h guardRecorder) Handle(_ context.Context, r slog.Record) error {
	attrs := map[string]string{}
	for _, a := range h.bound {
		attrs[a.Key] = a.Value.String()
	}
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.String()
		return true
	})
	h.store.mu.Lock()
	defer h.store.mu.Unlock()
	h.store.records = append(h.store.records, guardRecord{Level: r.Level, Msg: r.Message, Attrs: attrs})
	return nil
}

func (h guardRecorder) WithAttrs(as []slog.Attr) slog.Handler {
	return guardRecorder{store: h.store, bound: append(slices.Clone(h.bound), as...)}
}

func (h guardRecorder) WithGroup(string) slog.Handler { return h }

// guardRequest returns the context of a request in tenant id, none when id is
// empty, whose logger records into the returned store.
func guardRequest(t *testing.T, id tenant.ID) (context.Context, *guardLogStore) {
	t.Helper()
	store := &guardLogStore{}
	ctx := log.WithLogger(context.Background(), slog.New(guardRecorder{store: store}))
	if id != "" {
		ctx = tenanttest.Enter(t, ctx, id)
	}
	return ctx, store
}

func guardCaller(kind intake.SessionKind, conv ids.ConversationID, project ids.ProjectID) intake.Caller {
	return intake.Caller{
		Run:          ids.New[ids.RunID](),
		Session:      ids.New[ids.SessionID](),
		Kind:         kind,
		Conversation: conv,
		Project:      project,
		Tenant:       tenantA,
	}
}

// guardConversation stores a conversation of the tenant in ctx in state,
// which is StateDiscarding, StateDiscarded or anything else for an open one.
func guardConversation(t *testing.T, ctx context.Context, h *gorm.DB, state intake.ConversationState) ids.ConversationID {
	t.Helper()
	conv := ids.New[ids.ConversationID]()
	guardConversationAs(t, ctx, h, conv, state)
	return conv
}

func guardConversationAs(t *testing.T, ctx context.Context, h *gorm.DB, conv ids.ConversationID, state intake.ConversationState) {
	t.Helper()
	row := intake.ConversationRow{ID: string(conv), CreateKey: "create-" + string(conv), CreatedAt: born, ActiveAt: born}
	switch state {
	case intake.StateDiscarding:
		row.DiscardRequestedAt = &born
	case intake.StateDiscarded:
		row.DiscardRequestedAt, row.DiscardedAt = &born, &born
	}
	commit(t, ctx, h, func(tx *gorm.DB) error { return tx.Create(&row).Error })
}

// guardReads counts the queries run on h from now on.
func guardReads(t *testing.T, h *gorm.DB) *atomic.Int64 {
	t.Helper()
	var n atomic.Int64
	if err := h.Callback().Query().Before("gorm:query").Register("guard_test:reads", func(*gorm.DB) { n.Add(1) }); err != nil {
		t.Fatalf("register query counter: %v", err)
	}
	return &n
}

// guardAdmit builds a guard over h and src and admits a call to guardTool.
func guardAdmit(t *testing.T, ctx context.Context, h *gorm.DB, src intake.CallerSource, aud intake.Audience) (intake.Caller, error) {
	t.Helper()
	g, err := intake.NewGuard(intake.GuardConfig{DB: h, Callers: src})
	if err != nil {
		t.Fatalf("NewGuard: %v", err)
	}
	return intake.GuardAdmit(g, ctx, guardTool, aud)
}

// TestNewGuardRequiresDependencies checks that a guard needs both its
// database and its caller source, and that the error names the missing one.
func TestNewGuardRequiresDependencies(t *testing.T) {
	h := openIntakeDB(t)
	src := guardSource{}
	if _, err := intake.NewGuard(intake.GuardConfig{Callers: src}); err == nil || !strings.Contains(err.Error(), "DB") {
		t.Fatalf("without DB: %v", err)
	}
	if _, err := intake.NewGuard(intake.GuardConfig{DB: h}); err == nil || !strings.Contains(err.Error(), "Callers") {
		t.Fatalf("without Callers: %v", err)
	}
	if g, err := intake.NewGuard(intake.GuardConfig{DB: h, Callers: src}); err != nil || g == nil {
		t.Fatalf("with both: %v, %v", g, err)
	}
}

// TestGuardAdmitsIdentifiedCaller checks that every identified session is
// admitted to a query tool without reading, and an assistant session of an
// open conversation, project or global, to a tell or control tool.
func TestGuardAdmitsIdentifiedCaller(t *testing.T) {
	h := openIntakeDB(t)
	ctx, _ := guardRequest(t, tenantA)
	open := guardConversation(t, ctx, h, intake.StateIdle)
	reads := guardReads(t, h)

	for _, kind := range []intake.SessionKind{intake.SessionKindAssistant, "architect", "engineer", "review", ""} {
		want := guardCaller(kind, ids.New[ids.ConversationID](), ids.New[ids.ProjectID]())
		got, err := guardAdmit(t, ctx, h, guardSource{caller: want}, intake.AudienceAll)
		if err != nil || got != want {
			t.Fatalf("AudienceAll, kind %q: %+v, %v; want %+v", kind, got, err, want)
		}
	}
	if n := reads.Load(); n != 0 {
		t.Fatalf("AudienceAll ran %d queries, want none", n)
	}

	for name, project := range map[string]ids.ProjectID{"project": ids.New[ids.ProjectID](), "global": ""} {
		want := guardCaller(intake.SessionKindAssistant, open, project)
		got, err := guardAdmit(t, ctx, h, guardSource{caller: want}, intake.AudienceAssistant)
		if err != nil || got != want {
			t.Fatalf("AudienceAssistant, %s: %+v, %v; want %+v", name, got, err, want)
		}
	}
	if reads.Load() == 0 {
		t.Fatal("AudienceAssistant read no conversation")
	}
}

// TestGuardRefusesWithoutCaller checks that a request without a recognised
// run, without a tenant or in another tenant than the run's is refused with
// ErrNoCaller for both audiences.
func TestGuardRefusesWithoutCaller(t *testing.T) {
	h := openIntakeDB(t)
	inA, _ := guardRequest(t, tenantA)
	inB, _ := guardRequest(t, tenantB)
	none, _ := guardRequest(t, "")
	open := guardConversation(t, inA, h, intake.StateIdle)
	caller := guardSource{caller: guardCaller(intake.SessionKindAssistant, open, "")}

	cases := []struct {
		name string
		ctx  context.Context
		src  guardSource
	}{
		{"source has no caller", inA, guardSource{err: intake.ErrNoCaller}},
		{"no tenant", none, caller},
		{"another tenant", inB, caller},
	}
	for _, c := range cases {
		for _, aud := range []intake.Audience{intake.AudienceAll, intake.AudienceAssistant} {
			got, err := guardAdmit(t, c.ctx, h, c.src, aud)
			if !errors.Is(err, intake.ErrNoCaller) || got != (intake.Caller{}) {
				t.Fatalf("%s, audience %d: %+v, %v; want ErrNoCaller", c.name, aud, got, err)
			}
		}
	}
}

// TestGuardRefusesNonAssistantForAssistantTools checks that a session that is
// not an assistant session is refused a tell or control tool before any
// conversation is read.
func TestGuardRefusesNonAssistantForAssistantTools(t *testing.T) {
	h := openIntakeDB(t)
	ctx, _ := guardRequest(t, tenantA)
	discarding := guardConversation(t, ctx, h, intake.StateDiscarding)
	reads := guardReads(t, h)

	for _, kind := range []intake.SessionKind{"architect", "engineer", "review", ""} {
		src := guardSource{caller: guardCaller(kind, discarding, ids.New[ids.ProjectID]())}
		if _, err := guardAdmit(t, ctx, h, src, intake.AudienceAssistant); !errors.Is(err, intake.ErrNotAssistant) {
			t.Fatalf("kind %q: %v, want ErrNotAssistant", kind, err)
		}
	}
	if n := reads.Load(); n != 0 {
		t.Fatalf("%d queries ran, want none", n)
	}
}

// TestGuardRefusesDiscardingConversation checks that an assistant session of
// a conversation being or already discarded is refused a tell or control tool
// but not a query tool, and that another tenant's conversation with the same
// identifier is not what decides.
func TestGuardRefusesDiscardingConversation(t *testing.T) {
	h := openIntakeDB(t)
	inA, _ := guardRequest(t, tenantA)
	inB, _ := guardRequest(t, tenantB)

	for state, text := range map[intake.ConversationState]string{
		intake.StateDiscarding: "is being discarded",
		intake.StateDiscarded:  "has been discarded",
	} {
		src := guardSource{caller: guardCaller(intake.SessionKindAssistant, guardConversation(t, inA, h, state), "")}
		_, err := guardAdmit(t, inA, h, src, intake.AudienceAssistant)
		if !errors.Is(err, intake.ErrConversationDiscarded) || !strings.Contains(err.Error(), text) {
			t.Fatalf("%s: %v, want ErrConversationDiscarded saying %q", state, err, text)
		}
		if got, err := guardAdmit(t, inA, h, src, intake.AudienceAll); err != nil || got != src.caller {
			t.Fatalf("%s for AudienceAll: %+v, %v", state, got, err)
		}
	}

	shared := ids.New[ids.ConversationID]()
	guardConversationAs(t, inB, h, shared, intake.StateDiscarding)
	guardConversationAs(t, inA, h, shared, intake.StateIdle)
	callerA := guardCaller(intake.SessionKindAssistant, shared, "")
	if _, err := guardAdmit(t, inA, h, guardSource{caller: callerA}, intake.AudienceAssistant); err != nil {
		t.Fatalf("open in tenant A, discarding in tenant B, caller in A: %v", err)
	}
	callerB := callerA
	callerB.Tenant = tenantB
	if _, err := guardAdmit(t, inB, h, guardSource{caller: callerB}, intake.AudienceAssistant); !errors.Is(err, intake.ErrConversationDiscarded) {
		t.Fatalf("open in tenant A, discarding in tenant B, caller in B: %v, want ErrConversationDiscarded", err)
	}
}

// TestGuardMissingConversationIsFailure checks that an assistant caller whose
// conversation the tenant does not have is a failure, not a missing caller.
func TestGuardMissingConversationIsFailure(t *testing.T) {
	h := openIntakeDB(t)
	inA, _ := guardRequest(t, tenantA)
	inB, _ := guardRequest(t, tenantB)
	onlyB := guardConversation(t, inB, h, intake.StateIdle)

	for name, conv := range map[string]ids.ConversationID{
		"empty":            "",
		"unknown":          ids.New[ids.ConversationID](),
		"another tenant's": onlyB,
	} {
		src := guardSource{caller: guardCaller(intake.SessionKindAssistant, conv, "")}
		_, err := guardAdmit(t, inA, h, src, intake.AudienceAssistant)
		if !errors.Is(err, intake.ErrConversationNotFound) || errors.Is(err, intake.ErrNoCaller) {
			t.Fatalf("%s: %v, want ErrConversationNotFound and not ErrNoCaller", name, err)
		}
	}
}

// TestGuardPassesSourceFailure checks that a source error other than
// ErrNoCaller is returned unchanged.
func TestGuardPassesSourceFailure(t *testing.T) {
	h := openIntakeDB(t)
	ctx, _ := guardRequest(t, tenantA)
	boom := errors.New("agent unavailable")
	for _, aud := range []intake.Audience{intake.AudienceAll, intake.AudienceAssistant} {
		got, err := guardAdmit(t, ctx, h, guardSource{err: boom}, aud)
		if !errors.Is(err, boom) || err.Error() != boom.Error() || errors.Is(err, intake.ErrNoCaller) || got != (intake.Caller{}) {
			t.Fatalf("audience %d: %+v, %v; want %v unchanged", aud, got, err, boom)
		}
	}
}

// TestGuardLogsEveryCall checks that every path through the guard writes one
// record with the caller, the result and the level of its kind, through the
// request's logger.
func TestGuardLogsEveryCall(t *testing.T) {
	h := openIntakeDB(t)
	seed := inTenant(t, tenantA)
	open := guardConversation(t, seed, h, intake.StateIdle)
	discarding := guardConversation(t, seed, h, intake.StateDiscarding)
	project := ids.New[ids.ProjectID]()
	assistant := guardCaller(intake.SessionKindAssistant, open, project)
	engineer := guardCaller("engineer", "", project)
	handlerErr := errors.New("open /srv/deepflow/secret/path: handler failed")

	cases := []struct {
		name     string
		tenant   tenant.ID
		src      guardSource
		aud      intake.Audience
		handler  error // the handler's error when admitted
		result   string
		level    slog.Level
		withCall bool // the caller's attributes are written
		withConv bool
	}{
		{"ok, assistant", tenantA, guardSource{caller: assistant}, intake.AudienceAssistant, nil, "ok", slog.LevelInfo, true, true},
		{"ok, not assistant", tenantA, guardSource{caller: engineer}, intake.AudienceAll, nil, "ok", slog.LevelInfo, true, false},
		{"handler failed", tenantA, guardSource{caller: assistant}, intake.AudienceAssistant, handlerErr, "failed", slog.LevelWarn, true, true},
		{"no caller", tenantA, guardSource{err: intake.ErrNoCaller}, intake.AudienceAll, nil, "refused", slog.LevelError, false, false},
		{"no tenant", "", guardSource{caller: assistant}, intake.AudienceAll, nil, "refused", slog.LevelError, true, true},
		{"another tenant", tenantB, guardSource{caller: assistant}, intake.AudienceAll, nil, "refused", slog.LevelError, true, true},
		{"not assistant", tenantA, guardSource{caller: engineer}, intake.AudienceAssistant, nil, "refused", slog.LevelWarn, true, false},
		{"discarding", tenantA, guardSource{caller: guardCaller(intake.SessionKindAssistant, discarding, "")}, intake.AudienceAssistant, nil, "refused", slog.LevelWarn, true, true},
		{"source failed", tenantA, guardSource{err: errors.New("agent unavailable")}, intake.AudienceAll, nil, "failed", slog.LevelError, false, false},
		{"conversation missing", tenantA, guardSource{caller: guardCaller(intake.SessionKindAssistant, ids.New[ids.ConversationID](), "")}, intake.AudienceAssistant, nil, "failed", slog.LevelError, true, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx, store := guardRequest(t, c.tenant)
			g, err := intake.NewGuard(intake.GuardConfig{DB: h, Callers: c.src})
			if err != nil {
				t.Fatal(err)
			}
			caller, callErr := intake.GuardAdmit(g, ctx, guardTool, c.aud)
			if callErr == nil {
				if n := len(store.take()); n != 0 {
					t.Fatalf("admit of an admitted call wrote %d records", n)
				}
				callErr = c.handler
				intake.GuardFinish(g, ctx, caller, guardTool, callErr)
			}
			records := store.take()
			if len(records) != 1 {
				t.Fatalf("%d records, want 1: %+v", len(records), records)
			}
			r := records[0]
			if r.Msg != "intake tool call" || r.Level != c.level {
				t.Fatalf("record %q at %v, want %q at %v", r.Msg, r.Level, "intake tool call", c.level)
			}

			want := map[string]string{"tool": guardTool, "result": c.result}
			if c.tenant != "" {
				want["tenant_id"] = string(c.tenant)
			}
			if callErr != nil {
				want["class"] = guardWantClass(callErr)
			}
			if c.withCall {
				sc := c.src.caller
				want["run"], want["session"] = string(sc.Run), string(sc.Session)
				want["session_kind"], want["project"] = string(sc.Kind), string(sc.Project)
				if c.withConv {
					want["conversation"] = string(sc.Conversation)
				}
			}
			if !maps.Equal(r.Attrs, want) {
				t.Fatalf("attributes %v, want %v", r.Attrs, want)
			}
			for k, v := range r.Attrs {
				if strings.Contains(v, "/srv/deepflow/secret/path") {
					t.Fatalf("attribute %s = %q carries the error text", k, v)
				}
			}
		})
	}
}

// guardWantClass is the class the record of a call that ended in err carries.
func guardWantClass(err error) string {
	switch {
	case errors.Is(err, intake.ErrNoCaller):
		return "no-caller"
	case errors.Is(err, intake.ErrNotAssistant):
		return "not-assistant"
	case errors.Is(err, intake.ErrConversationDiscarded):
		return "conversation-discarded"
	}
	return "failed"
}
