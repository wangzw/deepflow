// Package assembly assembles the telemetry module over agent's capabilities:
// its descriptor, its instance and the adapters onto agent.
package assembly

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/complete"
	"github.com/wangzw/deepflow/internal/telemetry/migrations"
	"github.com/wangzw/deepflow/internal/telemetry/queue"
	"github.com/wangzw/deepflow/internal/telemetry/read"
	"github.com/wangzw/deepflow/internal/telemetry/receive"
	"github.com/wangzw/deepflow/internal/telemetry/writer"
)

// Options are what host gives the module.
type Options struct {
	// Settings are the module's settings; each must be positive.
	Settings telemetry.Options
	// Endpoint names the HTTP endpoint the receive route is mounted on; it must
	// not be empty.
	Endpoint string
}

func (o Options) validate() error {
	var errs []error
	if err := o.Settings.Validate(); err != nil {
		errs = append(errs, err)
	}
	if o.Endpoint == "" {
		errs = append(errs, errors.New("telemetry/assembly: Endpoint is required"))
	}
	return errors.Join(errs...)
}

// Module returns the descriptor of the telemetry module. It requires the
// database, the tenant catalog, the HTTP router and agent's Reads,
// TelemetrySupport and Callers, and takes the clock and the logging capability
// when they are provided. Its instance provides telemetry.Reads,
// telemetry.Receiver and querykind.Source, none exclusively, and it declares
// telemetry's migrations.
//
// New fails naming every invalid setting of o, an empty Endpoint and every
// capability it cannot take up. Init routes POST telemetry.ReceivePath on the
// endpoint o.Endpoint names to the receiver and registers nothing else. Start
// marks the runs possibly incomplete, then starts the writer and the
// completion's triggers; a failed marking fails Start and starts neither. Stop
// stops the triggers, then the writer, which writes what its queue holds; it
// attempts both and joins their errors. Start and Stop hand their parts a
// context carrying the logger the logging capability names after the module.
func Module(o Options) core.Module {
	return core.Module{
		Name: telemetry.ModuleName,
		Requires: []core.Requirement{
			{Token: (*db.Database)(nil)},
			{Token: (*tenant.Catalog)(nil)},
			{Token: (*speedhttp.Router)(nil)},
			{Token: (*agent.Reads)(nil)},
			{Token: (*agent.TelemetrySupport)(nil)},
			{Token: (*agent.Callers)(nil)},
			{Token: (*clock.Clock)(nil), Optional: true},
			{Token: (*log.Logger)(nil), Optional: true},
		},
		Provides: []core.Provision{
			{Token: (*telemetry.Reads)(nil)},
			{Token: (*telemetry.Receiver)(nil)},
			{Token: (*querykind.Source)(nil)},
		},
		Resources: []any{db.Migrations{FS: migrations.FS}},
		New: func(_ context.Context, reg *core.Registry) (any, error) {
			if err := o.validate(); err != nil {
				return nil, err
			}
			d, err := resolve(reg)
			if err != nil {
				return nil, err
			}
			return build(o.Settings, d)
		},
		Init: func(_ context.Context, reg *core.Registry, v any) error {
			inst, err := instanceOf(v)
			if err != nil {
				return err
			}
			router, err := core.Resolve[speedhttp.Router](reg)
			if err != nil {
				return fmt.Errorf("telemetry/assembly: %w", err)
			}
			return inst.mount(router, o.Endpoint)
		},
		Start: func(ctx context.Context, reg *core.Registry, v any) error {
			inst, err := instanceOf(v)
			if err != nil {
				return err
			}
			return inst.start(logContext(ctx, reg))
		},
		Stop: func(ctx context.Context, reg *core.Registry, v any) error {
			inst, err := instanceOf(v)
			if err != nil {
				return nil
			}
			return inst.stop(logContext(ctx, reg))
		},
	}
}

// logContext returns ctx carrying the module's logger from reg, or ctx as it
// is when reg provides no logging capability.
func logContext(ctx context.Context, reg *core.Registry) context.Context {
	if named, err := log.ContextFor(ctx, reg, telemetry.ModuleName); err == nil {
		return named
	}
	return ctx
}

func instanceOf(v any) (*instance, error) {
	inst, ok := v.(*instance)
	if !ok || inst == nil {
		return nil, fmt.Errorf("telemetry/assembly: the instance is %T, not the module's", v)
	}
	return inst, nil
}

// deps is what the module's parts are built on.
type deps struct {
	db          *gorm.DB
	tenants     complete.Tenants
	runs        runSource
	transcripts transcriptSource
	backfill    backfillSource
	callers     callerSource
	clock       clock.Clock
}

func resolve(reg *core.Registry) (deps, error) {
	var errs []error
	database := take[db.Database](reg, &errs)
	catalog := take[tenant.Catalog](reg, &errs)
	reads := take[agent.Reads](reg, &errs)
	support := take[agent.TelemetrySupport](reg, &errs)
	agentCallers := take[agent.Callers](reg, &errs)
	if err := errors.Join(errs...); err != nil {
		return deps{}, err
	}
	return deps{
		db:          database.DB(),
		tenants:     catalog,
		runs:        reads,
		transcripts: support,
		backfill:    support,
		callers:     agentCallers,
		clock:       clock.Of(reg),
	}, nil
}

func take[T any](reg *core.Registry, errs *[]error) T {
	v, err := core.Resolve[T](reg)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("telemetry/assembly: %w", err))
	}
	return v
}

// build constructs the module's parts in dependency order on d.
func build(s telemetry.Options, d deps) (*instance, error) {
	seq := changeseq.New()
	q := queue.New(s.QueueLimit, d.clock.Now)
	w, err := writer.New(writer.Config{
		DB: d.db, Queue: q, Seq: seq, Tenants: d.tenants, Clock: d.clock,
		RawEventRetention: s.RawEventRetention, CommandTextLimit: s.CommandTextLimit,
	})
	if err != nil {
		return nil, err
	}
	reader := read.New(d.db, seq)
	c, err := complete.New(complete.Config{
		DB: d.db, Tenants: d.tenants, Flusher: w, Applier: w,
		Runs:        runRecords{src: d.runs},
		Transcripts: transcripts{src: d.transcripts, limit: s.CommandTextLimit},
		Usage:       backfiller{src: d.backfill},
		Seq:         seq, Clock: d.clock, CommandTextLimit: s.CommandTextLimit,
	})
	if err != nil {
		return nil, err
	}
	recv, err := receive.New(receive.Config{
		Queue: q, Callers: callers{src: d.callers}, Clock: d.clock,
		CommandTextLimit: s.CommandTextLimit, RequestSizeLimit: s.RequestSizeLimit,
	})
	if err != nil {
		return nil, err
	}
	return &instance{Reader: reader, completer: c, writer: w, receiver: recv}, nil
}

// mount routes POST telemetry.ReceivePath on the endpoint named endpoint to
// the receiver.
func (i *instance) mount(r speedhttp.Router, endpoint string) error {
	ep, err := r.Endpoint(endpoint)
	if err != nil {
		return fmt.Errorf("telemetry/assembly: endpoint %q: %w", endpoint, err)
	}
	ep.Route(http.MethodPost, telemetry.ReceivePath, gin.WrapH(i.receiver.Handler()))
	return nil
}
