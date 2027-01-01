package assembly

import (
	"context"

	"github.com/vislake/speed/pkg/authn"
	"github.com/vislake/speed/pkg/clock"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/internal/querykinds"
	"github.com/wangzw/deepflow/internal/agent/internal/store"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/agent/runner"
	"github.com/wangzw/deepflow/internal/agent/runtoken"
	"github.com/wangzw/deepflow/internal/agent/tools"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
)

// sessions names agent.Sessions for embedding: a field named Sessions would
// hide the Sessions method of agent.RecordReads.
type sessions = agent.Sessions

// module is the instance agent's New builds: agent.Sessions through the
// runner, agent.Reads through the store's record reads and the runner's
// outputs, agent.TelemetrySupport, agent.Callers and querykind.Source.
type module struct {
	sessions
	agent.RecordReads

	runner *runner.Runner
	store  *store.Store
	tools  []tools.Tool
	roster tenant.Catalog
	clock  clock.Clock
}

var (
	_ runner.Store           = port.Store(nil)
	_ runtoken.Lookup        = port.Store(nil)
	_ tools.Store            = port.Store(nil)
	_ port.Store             = (*store.Store)(nil)
	_ tools.Callers          = agent.Callers(nil)
	_ agent.Sessions         = (*module)(nil)
	_ agent.Reads            = (*module)(nil)
	_ agent.TelemetrySupport = (*module)(nil)
	_ agent.Callers          = (*module)(nil)
	_ querykind.Source       = (*module)(nil)
	_ parts                  = (*module)(nil)
	_ authn.Verifier         = (*runtoken.Verifier)(nil)
)

func (m *module) RunOutput(ctx context.Context, run ids.RunID, stream agent.OutputStream, from int64, limit int) (agent.Output, error) {
	return m.runner.RunOutput(ctx, run, stream, from, limit)
}

func (m *module) LiveOutput(ctx context.Context, run ids.RunID, from int64, wait bool) (agent.LiveChunk, error) {
	return m.runner.LiveOutput(ctx, run, from, wait)
}

func (m *module) RunCommands(ctx context.Context, run ids.RunID) (agent.TranscriptCommands, error) {
	return m.runner.RunCommands(ctx, run)
}

func (m *module) BackfillUsage(ctx context.Context, tx *gorm.DB, run ids.RunID, u agent.UsageBackfill) error {
	return m.store.BackfillUsage(ctx, tx, run, u)
}

func (*module) CallerOf(ctx context.Context) (agent.Caller, error) { return runtoken.CallerOf(ctx) }

func (*module) Kinds() []querykind.Kind { return querykinds.Kinds() }

func (m *module) assistant() agent.AssistantSessions { return m.runner.Assistant() }

func (m *module) verifier() *runtoken.Verifier { return runtoken.NewVerifier(m.store, m.clock) }

// TenantLayer returns runtoken.Layer over c: the identify-stage layer that
// enters the tenant of the run whose token speed's gate verified, for host to
// apply on the endpoints sessions call.
func TenantLayer(c tenant.Catalog) speedhttp.Middleware { return runtoken.Layer(c) }
