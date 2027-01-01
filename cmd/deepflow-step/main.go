// Command deepflow-step is the program every script step runs.
package main

import (
	"context"
	"os"

	"github.com/vislake/speed/pkg/hostrun"

	"github.com/wangzw/deepflow/internal/stepkit"
	"github.com/wangzw/deepflow/internal/train/steps"
)

func main() {
	ctx, stop := hostrun.SignalContext(context.Background())
	code := stepkit.Main(ctx, steps.Subcommands(os.Stdout, os.Stderr), os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}
