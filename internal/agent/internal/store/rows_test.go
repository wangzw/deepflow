package store

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/money"
)

var t0 = time.Date(2027, 1, 1, 8, 0, 0, 123456789, time.UTC)

func ptr[T any](v T) *T { return &v }

// fullRows returns one row of every type with every column set, and minimalRows
// rows with only the required columns, with empty lists, and with an outcome
// whose time is zero.
func fullRows() []any {
	outcome := &agent.Outcome{
		Kind: agent.OutcomeValidResult,
		Result: &agent.Result{
			Kind:    "implementation",
			Replies: []agent.Reply{{To: "q1", Text: "yes"}, {To: "m1", Text: "done"}},
			Raw:     json.RawMessage(`{"kind":"implementation","replies":[{"to":"q1","text":"yes"}]}`),
		},
		Problems:            []string{"one", "two"},
		ResetAt:             t0.Add(time.Hour),
		UnconfirmedMessages: []agent.MessageID{"m2"},
	}
	return []any{
		&SessionRow{
			ID: "s1", StartKey: "key-1", Kind: agent.KindReviewer, ProjectID: "p1", ItemID: "i1", SubmissionID: "sub1",
			State: agent.SessionIdle, SandboxID: "sb1", BriefVersion: "v3", CreatedAt: t0, EndedAt: ptr(t0.Add(time.Minute)),
			Launch: &port.LaunchConfig{
				Image: "img", WorkDir: "/work", MemoryDir: "/mem", Env: map[string]string{"A": "b"},
				Mounts: []port.Mount{{Host: "/h", Sandbox: "/s", ReadOnly: true}, {Host: "/h2", Sandbox: "/s2"}},
			},
		},
		&RunRow{
			ID: "r1", SessionID: "s1", IdempotencyKey: "run-key", Message: "do it", CommandLine: []string{"claude", "-p"},
			AllowedKinds: []string{"a", "b"}, Credentials: []string{"github"}, FreshTranscript: true,
			EndedArchitect: agent.EndedReopen, CommandID: "c1", UnknownReason: "timeout", StartedAt: t0,
			EndedAt: ptr(t0.Add(time.Minute)), StopRequestedAt: ptr(t0.Add(time.Second)), Interrupted: true, TerminatedByUser: true,
			OutcomeKind: ptr(agent.OutcomeValidResult), Outcome: outcome, ModelName: "opus",
			EndValueCost: ptr(money.MicroUSD(1500000)), EndValueNoCost: true, EndValueMissing: "not_left",
			UsageCost: ptr(money.MicroUSD(7)), UsageNoCost: true, UsageSource: agent.UsageSourceBackfill,
			UsagePossiblyLow: true, TokenDigest: "digest",
		},
		&RunModelUsageRow{RunID: "r1", Role: UsageRoleEnd, ModelName: "opus", InputTokens: 1, OutputTokens: 2, CacheReadTokens: 3, CacheWriteTokens: 4},
		&InputMessageRow{RunID: "r1", ID: "m1", Seq: 1, Purpose: agent.PurposeUser, Text: "hi", WrittenAt: ptr(t0), ConfirmedAt: ptr(t0.Add(time.Second))},
		&QuestionRow{
			ID: "q1", RunID: "r1", SessionID: "s1", TargetItemID: "i2", TargetProjectID: "p2", Text: "why", AskedAt: t0,
			AnswerText: "because", AnswerSource: agent.AnswerFromRun, AnswerRunID: "r1", AnsweredAt: ptr(t0.Add(time.Hour)),
		},
		&RunChangeRow{
			Stream: agent.ProjectStream("p1"), Seq: 1, Kind: agent.ChangeOutcome, At: t0, RunID: "r1", SessionID: "s1",
			QuestionID: "q1", MessageID: "m1", Purpose: agent.PurposeUser, Outcome: outcome,
		},
	}
}

func minimalRows() []any {
	return []any{
		&SessionRow{ID: "s2", Kind: agent.KindAssistant, ConversationID: "conv", State: agent.SessionRunning, CreatedAt: t0},
		&RunRow{ID: "r2", SessionID: "s2", StartedAt: t0},
		&RunRow{
			ID: "r3", SessionID: "s2", StartedAt: t0, CommandLine: []string{}, AllowedKinds: []string{}, Credentials: []string{},
			OutcomeKind: ptr(agent.OutcomeNoResult), Outcome: &agent.Outcome{Kind: agent.OutcomeNoResult, Problems: []string{}},
		},
		&RunModelUsageRow{RunID: "r2", Role: UsageRoleUsage, ModelName: "m"},
		&InputMessageRow{RunID: "r2", ID: "m1", Seq: 1, Purpose: agent.PurposeFirstInput},
		&QuestionRow{ID: "q2", RunID: "r2", SessionID: "s2", AskedAt: t0},
		&RunChangeRow{Stream: agent.AssistantStream, Seq: 1, Kind: agent.ChangeSessionEnded, At: t0},
	}
}

// TestRowsRoundTrip checks that every row type comes back from its table
// unchanged, for nil and empty lists, nested objects, zero and set times, and
// an outcome with a result and replies.
func TestRowsRoundTrip(t *testing.T) {
	ctxA, _ := tenantContexts(t)
	handle := openDB(t).WithContext(ctxA)

	for _, group := range [][]any{fullRows(), minimalRows()} {
		for _, row := range group {
			if err := handle.Create(row).Error; err != nil {
				t.Fatalf("create %T: %v", row, err)
			}
			got := reflect.New(reflect.TypeOf(row).Elem()).Interface()
			if err := handle.Where(row).First(got).Error; err != nil {
				t.Fatalf("read %T: %v", row, err)
			}
			setTenant(row, tenantA)
			assertRowEqual(t, got, row)
		}
	}
}

func setTenant(row any, id tenant.ID) {
	reflect.ValueOf(row).Elem().FieldByName("TenantID").SetString(string(id))
}

// assertRowEqual compares two rows field by field, times with Equal.
func assertRowEqual(t *testing.T, got, want any) {
	t.Helper()
	gv, wv := reflect.ValueOf(got).Elem(), reflect.ValueOf(want).Elem()
	for i := range wv.NumField() {
		name := wv.Type().Field(i).Name
		if !equalValue(gv.Field(i), wv.Field(i)) {
			t.Errorf("%T.%s = %+v, want %+v", want, name, gv.Field(i).Interface(), wv.Field(i).Interface())
		}
	}
}

var timeType = reflect.TypeOf(time.Time{})

func equalValue(got, want reflect.Value) bool {
	switch {
	case want.Type() == timeType:
		return got.Interface().(time.Time).Equal(want.Interface().(time.Time))
	case want.Kind() == reflect.Pointer:
		if want.IsNil() || got.IsNil() {
			return want.IsNil() == got.IsNil()
		}
		return equalValue(got.Elem(), want.Elem())
	case want.Kind() == reflect.Struct:
		for i := range want.NumField() {
			if !equalValue(got.Field(i), want.Field(i)) {
				return false
			}
		}
		return true
	case want.Kind() == reflect.Slice:
		if want.IsNil() != got.IsNil() || want.Len() != got.Len() {
			return false
		}
		for i := range want.Len() {
			if !equalValue(got.Index(i), want.Index(i)) {
				return false
			}
		}
		return true
	}
	return reflect.DeepEqual(got.Interface(), want.Interface())
}

// TestRowsTenantScoped checks that a row written in one tenant is invisible in
// the other and that a scoped statement without a tenant fails.
func TestRowsTenantScoped(t *testing.T) {
	ctxA, ctxB := tenantContexts(t)
	handle := openDB(t)

	if err := handle.WithContext(ctxA).Create(&SessionRow{ID: "s1", Kind: agent.KindDispatcher, ProjectID: "p1", State: agent.SessionIdle, CreatedAt: t0}).Error; err != nil {
		t.Fatal(err)
	}
	var got []SessionRow
	if err := handle.WithContext(ctxB).Find(&got).Error; err != nil || len(got) != 0 {
		t.Fatalf("tenant B reads %d rows, err %v; want none", len(got), err)
	}
	if err := handle.WithContext(ctxA).Find(&got).Error; err != nil || len(got) != 1 || got[0].TenantID != tenantA {
		t.Fatalf("tenant A reads %+v, err %v; want its row", got, err)
	}
	if err := handle.WithContext(ctxB).Create(&SessionRow{ID: "s1", Kind: agent.KindDispatcher, ProjectID: "p1", State: agent.SessionIdle, CreatedAt: t0}).Error; err != nil {
		t.Fatalf("the same identifier in tenant B: %v", err)
	}
	if err := handle.Find(&got).Error; !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Fatalf("read without tenant: err = %v, want ErrNoTenantInContext", err)
	}
}
