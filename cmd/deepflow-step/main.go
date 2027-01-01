// Command deepflow-step is the program every script step runs.
package main

import (
	"context"
	"os"

	"github.com/vislake/speed/pkg/hostrun"

	flowsteps "github.com/wangzw/deepflow/internal/flow/steps"
	"github.com/wangzw/deepflow/internal/stepkit"
	trainsteps "github.com/wangzw/deepflow/internal/train/steps"
)

func main() {
	ctx, stop := hostrun.SignalContext(context.Background())
	subcommands := append(trainsteps.Subcommands(os.Stdout, os.Stderr), flowsteps.Subcommands(os.Stdout, os.Stderr)...)
	code := stepkit.Main(ctx, subcommands, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}
