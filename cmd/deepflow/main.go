// Command deepflow is the deepflow service.
package main

import (
	"context"
	"os"

	"github.com/wangzw/deepflow/internal/host"
)

func main() {
	os.Exit(host.Main(context.Background(), os.Args[1:], os.Stdout, os.Stderr))
}
