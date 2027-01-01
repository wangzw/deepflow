// Command deepflow-step is the program every script step runs.
package main

import (
	"context"
	"os"

	"github.com/vislake/speed/pkg/hostrun"

	"github.com/wangzw/deepflow/internal/stepkit"
)

func main() {
	ctx, stop := hostrun.SignalContext(context.Background())
	code := stepkit.Main(ctx, nil, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}
