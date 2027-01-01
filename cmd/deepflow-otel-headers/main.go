// Command deepflow-otel-headers is the otelHeadersHelper of a session: it
// prints the Authorization header that carries the run token.
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
)

const scheme = "DeepflowRun"

const variablePrefix = "DEEPFLOW_RUN_TOKEN_" //nolint:gosec // G101: an environment variable name prefix, not a credential

const noHeaders = "{}\n"

func main() {
	os.Exit(run(os.Args[1:], os.Environ(), os.Stdout, os.Stderr))
}

func run(args, environ []string, stdout, stderr io.Writer) int {
	if len(args) > 0 {
		return refuse(stdout, stderr, 2, "no argument is accepted")
	}
	var values []string
	for _, entry := range environ {
		name, value, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(name, variablePrefix) {
			values = append(values, value)
		}
	}
	if len(values) != 1 {
		return refuse(stdout, stderr, 1, fmt.Sprintf("expected exactly one %s* variable, found %d", variablePrefix, len(values)))
	}
	if !usable(values[0]) {
		return refuse(stdout, stderr, 1, "the run token variable's value is not usable")
	}
	out, err := json.Marshal(map[string]string{"Authorization": scheme + " " + values[0]})
	if err != nil {
		return refuse(stdout, stderr, 1, "the header cannot be encoded")
	}
	_, _ = stdout.Write(append(out, '\n'))
	return 0
}

func refuse(stdout, stderr io.Writer, code int, reason string) int {
	_, _ = io.WriteString(stdout, noHeaders)
	_, _ = fmt.Fprintf(stderr, "deepflow-otel-headers: %s\n", reason)
	return code
}

// usable reports whether value is a non-empty token68: letters, digits and
// -._~+/, then any number of trailing '='.
func usable(value string) bool {
	body := strings.TrimRight(value, "=")
	if body == "" {
		return false
	}
	for _, r := range body {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case strings.ContainsRune("-._~+/", r):
		default:
			return false
		}
	}
	return true
}
