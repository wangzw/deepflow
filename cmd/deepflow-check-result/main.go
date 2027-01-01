// Command deepflow-check-result checks the result file of a run against the
// kinds the run allows. It reads expect.json and result.json from the
// directory named by DEEPFLOW_RUN_DIR and exits 0 for a valid result, 1 for a
// result that is not valid and 2 when the check could not be made.
package main

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"

	"github.com/wangzw/deepflow/internal/agent/results"
)

const usage = `usage: deepflow-check-result

Checks result.json in the directory named by the environment variable ` + results.RunDirEnv + `
against the kinds listed in expect.json. Takes no arguments.

exit 0  the result is valid; prints "ok <kind>"
exit 1  the result is not valid; prints one line per problem, "<path>: <message>"
exit 2  the check could not be made
`

func main() {
	os.Exit(run(os.Args[1:], os.Getenv, os.Stdout, os.Stderr))
}

func run(args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	if len(args) > 0 {
		if len(args) == 1 && (args[0] == "-h" || args[0] == "--help") {
			_, _ = fmt.Fprint(stdout, usage)
			return results.ExitValid
		}
		_, _ = fmt.Fprint(stderr, "deepflow-check-result: takes no arguments\n"+usage)
		return results.ExitCannotCheck
	}
	dir := getenv(results.RunDirEnv)
	if dir == "" {
		_, _ = fmt.Fprintf(stderr, "deepflow-check-result: cannot check: %s is not set\n", results.RunDirEnv)
		return results.ExitCannotCheck
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "deepflow-check-result: cannot check: the run directory cannot be opened: %v\n", err)
		return results.ExitCannotCheck
	}
	defer func() { _ = root.Close() }()

	expectData, err := readFile(root, results.ExpectFile)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "deepflow-check-result: cannot check: %s cannot be read: %v\n", results.ExpectFile, err)
		return results.ExitCannotCheck
	}
	expect, err := results.ParseExpect(expectData)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "deepflow-check-result: cannot check: %v\n", err)
		return results.ExitCannotCheck
	}

	data, err := readFile(root, results.ResultFile)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		_, _ = fmt.Fprintf(stderr, "/: the result file %s does not exist\n", results.ResultFile)
		return results.ExitInvalid
	case err != nil:
		_, _ = fmt.Fprintf(stderr, "deepflow-check-result: cannot check: %s cannot be read: %v\n", results.ResultFile, err)
		return results.ExitCannotCheck
	}

	checked, err := results.Check(expect.Kinds, data)
	var invalid *results.InvalidError
	switch {
	case errors.As(err, &invalid):
		for _, reason := range invalid.Reasons() {
			_, _ = fmt.Fprintln(stderr, reason)
		}
		return results.ExitInvalid
	case err != nil:
		_, _ = fmt.Fprintf(stderr, "deepflow-check-result: cannot check: %v\n", err)
		return results.ExitCannotCheck
	}
	_, _ = fmt.Fprintf(stdout, "ok %s\n", checked.Kind)
	return results.ExitValid
}

// readFile reads at most one byte more than a result file may hold, so that
// Check still sees an oversized file as oversized.
func readFile(root *os.Root, name string) ([]byte, error) {
	f, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	return io.ReadAll(io.LimitReader(f, results.MaxResultBytes+1))
}
