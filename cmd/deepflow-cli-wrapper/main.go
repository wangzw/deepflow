// Command deepflow-cli-wrapper is the platform CLI wrapper of package cliwrap, installed in the
// program directory as bin/<cli> for each bundled CLI.
package main

import (
	"os"

	"github.com/wangzw/deepflow/internal/exec/cliwrap"
)

func main() {
	os.Exit(cliwrap.Main(os.Args, os.Environ(), os.Stderr))
}
