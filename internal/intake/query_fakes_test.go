package intake

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

// queryFakeKind is a kind with programmed answers that records what it
// receives.
type queryFakeKind struct {
	desc querykind.Descriptor

	mu       sync.Mutex
	page     querykind.Page
	record   querykind.Record
	err      error
	lists    []queryFakeListCall
	gets     []queryFakeGetCall
	getsByID map[string]querykind.Record
}

type queryFakeListCall struct {
	Tx     *gorm.DB
	Req    querykind.ListRequest
	Tenant tenant.ID
}

type queryFakeGetCall struct {
	Tx     *gorm.DB
	ID     string
	Tenant tenant.ID
}

func (k *queryFakeKind) Descriptor() querykind.Descriptor { return k.desc }

func (k *queryFakeKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	id, _ := tenant.FromContext(ctx)
	k.lists = append(k.lists, queryFakeListCall{Tx: tx, Req: req, Tenant: id})
	return k.page, k.err
}

func (k *queryFakeKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	tid, _ := tenant.FromContext(ctx)
	k.gets = append(k.gets, queryFakeGetCall{Tx: tx, ID: id, Tenant: tid})
	if k.err != nil {
		return nil, k.err
	}
	if r, ok := k.getsByID[id]; ok {
		return r, nil
	}
	return k.record, nil
}

func (k *queryFakeKind) listCalls() []queryFakeListCall {
	k.mu.Lock()
	defer k.mu.Unlock()
	return append([]queryFakeListCall(nil), k.lists...)
}

func (k *queryFakeKind) getCalls() []queryFakeGetCall {
	k.mu.Lock()
	defer k.mu.Unlock()
	return append([]queryFakeGetCall(nil), k.gets...)
}

// queryFakeDescriptor describes module.name with a string filter "state"
// limited to two values and an integer filter "n".
func queryFakeDescriptor(module, name string) querykind.Descriptor {
	return querykind.Descriptor{
		Name:        module + "." + name,
		Module:      module,
		Description: "The " + name + " of " + module + ".",
		Fields: []querykind.Field{
			{Name: "id", Type: querykind.FieldID, Description: "Identifier."},
			{Name: "body", Type: querykind.FieldText, Description: "Text."},
		},
		Filters: []querykind.Filter{
			{Name: "state", Type: querykind.FieldString, Description: "State.", Values: []string{"open", "done"}},
			{Name: "n", Type: querykind.FieldInteger, Description: "Number."},
		},
	}
}

// queryTestTenant is the tenant of the context queryTestContext returns.
const queryTestTenant tenant.ID = "t_query"

func queryTestContext(t *testing.T) context.Context {
	t.Helper()
	return tenanttest.Enter(t, context.Background(), queryTestTenant)
}

// queryTestDB opens a database without any migration.
func queryTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	return sqlitetest.Open(t).DB()
}

// queryPost sends body as JSON to tl, whose handler runs in ctx.
func queryPost(ctx context.Context, tl tool, body any) *httptest.ResponseRecorder {
	gin.SetMode(gin.TestMode)
	raw, err := json.Marshal(body)
	if err != nil {
		panic(err)
	}
	d := tl.Operation.Descriptor()
	r := gin.New()
	r.Handle(d.Method, d.Path, tl.Handler)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(d.Method, d.Path, bytes.NewReader(raw)).WithContext(ctx)
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(rec, req)
	return rec
}

// queryProblem decodes the problem document of a failed call.
func queryProblem(t *testing.T, rec *httptest.ResponseRecorder) (status int, typ, detail string) {
	t.Helper()
	var p struct {
		Type   string `json:"type"`
		Detail string `json:"detail"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
		t.Fatalf("body %q is not a problem document: %v", rec.Body, err)
	}
	return rec.Code, p.Type, p.Detail
}
