package host

import (
	"github.com/vislake/speed/pkg/core"

	"github.com/wangzw/deepflow/internal/reconcile"
	reconcileassembly "github.com/wangzw/deepflow/internal/reconcile/assembly"
)

// wireReconcile returns the reconcile module with the options of in.cfg, or
// an error naming every option that is not positive.
func wireReconcile(in wireInput) ([]core.Module, error) {
	o := reconcileOptions(in.cfg)
	if err := o.Validate(); err != nil {
		return nil, err
	}
	return []core.Module{reconcileassembly.Module(o)}, nil
}

// reconcileOptions returns reconcile's options for cfg: the check interval,
// the grace before a leftover sandbox is destroyed and the two limits of the
// global assistant's runs.
func reconcileOptions(cfg Config) reconcile.Options {
	return reconcile.Options{
		CheckInterval:        cfg.Sessions.CheckInterval,
		LeftoverSandboxGrace: cfg.Sessions.LeftoverSandboxGrace,
		AssistantSilentFor:   cfg.Sessions.AssistantSilentFor,
		AssistantStopGrace:   cfg.Sessions.AssistantStopGrace,
	}
}
