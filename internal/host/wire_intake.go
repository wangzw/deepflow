package host

import (
	"context"
	"errors"
	"fmt"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/intake"
	intakeassembly "github.com/wangzw/deepflow/internal/intake/assembly"
)

const (
	// intakeKindsModule provides host's lifecycle kind to intake.
	intakeKindsModule = ModuleName + ".intake-kinds"
	// intakeServiceLogModule provides intake's reader of the service log.
	intakeServiceLogModule = ModuleName + ".intake-servicelog"
)

// errIntakeServiceLog is what intake gets for a read of the service log that
// failed for a reason other than its request. Its text names no file.
var errIntakeServiceLog = errors.New("host: reading the service log failed")

// wireIntake returns intake's module with the limit of in.cfg, its tools on
// the tools endpoint and its dispatch started once in.listenersOpen closes,
// and the glue modules that give it host's lifecycle kind and the service
// log, or an error naming the limit's setting when the limit is not positive.
func wireIntake(in wireInput) ([]core.Module, error) {
	o := intakeOptions(in)
	if err := o.Intake.Validate(); err != nil {
		return nil, fmt.Errorf("%s: %w", keyAssistantInvalidResultLimit, err)
	}
	return []core.Module{intakeassembly.Module(o), intakeKinds(), intakeServiceLogGlue(in.cfg.Paths.DataDir)}, nil
}

// intakeOptions returns intake's options for in.
func intakeOptions(in wireInput) intakeassembly.Options {
	return intakeassembly.Options{
		Intake:        intake.Options{GlobalLimit: in.cfg.Sessions.AssistantInvalidResultLimit},
		ToolsEndpoint: endpointTools,
		ListenersOpen: in.listenersOpen,
	}
}

// intakeKinds returns the module that provides host's lifecycle kind over the
// database as a query source.
func intakeKinds() core.Module {
	return core.Module{
		Name:     intakeKindsModule,
		Requires: []core.Requirement{{Token: (*db.Database)(nil)}},
		Provides: []core.Provision{{Token: (*querykind.Source)(nil)}},
		New: func(_ context.Context, reg *core.Registry) (any, error) {
			database, err := core.Resolve[db.Database](reg)
			if err != nil {
				return nil, err
			}
			return lifecycleSource{kind: NewLifecycleKind(database.DB())}, nil
		},
	}
}

// lifecycleSource delivers host's lifecycle kind.
type lifecycleSource struct{ kind querykind.Kind }

func (s lifecycleSource) Kinds() []querykind.Kind { return []querykind.Kind{s.kind} }

// intakeServiceLogGlue returns the module that provides intake's reader of
// the service log under dataDir.
func intakeServiceLogGlue(dataDir string) core.Module {
	return core.Module{
		Name:     intakeServiceLogModule,
		Provides: []core.Provision{{Token: (*intake.ServiceLog)(nil)}},
		New: func(context.Context, *core.Registry) (any, error) {
			return intakeServiceLog{log: NewServiceLog(dataDir)}, nil
		},
	}
}

// intakeServiceLog is intake's reader of the service log over host's.
type intakeServiceLog struct{ log *ServiceLog }

// Read passes req to host's reader and its page back field by field. A
// request or a position host's reader refuses matches
// intake.ErrQueryBadOffset; any other failure is errIntakeServiceLog.
func (l intakeServiceLog) Read(ctx context.Context, req intake.QueryLogRequest) (intake.QueryLogPage, error) {
	page, err := l.log.Read(ctx, LogRequest{
		From: req.From, Limit: req.Limit, Since: req.Since, Until: req.Until, Module: req.Module, Contains: req.Contains,
	})
	switch {
	case errors.Is(err, ErrInvalidLogRequest), errors.Is(err, ErrInvalidPosition):
		return intake.QueryLogPage{}, fmt.Errorf("%w: %w", intake.ErrQueryBadOffset, err)
	case err != nil:
		return intake.QueryLogPage{}, errIntakeServiceLog
	}
	out := intake.QueryLogPage{Next: page.Next, AtEnd: page.AtEnd}
	for _, item := range page.Items {
		out.Items = append(out.Items, intake.QueryLogItem{
			Position: item.Position, Record: item.Record, Truncated: item.Truncated, Gap: item.Gap,
		})
	}
	return out, nil
}
