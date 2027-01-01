package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/agent"
)

const (
	asProgram = "DEEPFLOW_OTEL_HEADERS_TEST_AS_PROGRAM"
	varA      = "DEEPFLOW_RUN_TOKEN_0123456789abcdef0123456789abcdef"
	varB      = "DEEPFLOW_RUN_TOKEN_fedcba9876543210fedcba9876543210"
	fakeA     = "fake-A.value_1~+/x="
	fakeB     = "fake-B.value_2"
)

func TestMain(m *testing.M) {
	if os.Getenv(asProgram) == "1" {
		main()
		return
	}
	os.Exit(m.Run())
}

func drive(t *testing.T, args []string, environ ...string) (stdout, stderr string, code int) {
	t.Helper()
	var out, errOut bytes.Buffer
	code = run(args, environ, &out, &errOut)
	return out.String(), errOut.String(), code
}

func requireRefused(t *testing.T, stdout, stderr string, code, want int, secrets ...string) {
	t.Helper()
	if stdout != "{}\n" {
		t.Errorf("stdout = %q, want {}", stdout)
	}
	if code != want {
		t.Errorf("exit = %d, want %d", code, want)
	}
	if strings.Count(stderr, "\n") != 1 || !strings.HasSuffix(stderr, "\n") {
		t.Errorf("stderr = %q, want one line", stderr)
	}
	for _, s := range secrets {
		if strings.Contains(stdout, s) || strings.Contains(stderr, s) {
			t.Errorf("a value appears in the output")
		}
	}
}

func TestExactlyOneVariable(t *testing.T) {
	stdout, stderr, code := drive(t, nil, "PATH=/bin", varA+"="+fakeA, "HOME=/x")
	if code != 0 || stderr != "" {
		t.Fatalf("exit = %d, stderr = %q", code, stderr)
	}
	if !strings.HasSuffix(stdout, "}\n") || strings.Count(stdout, "\n") != 1 {
		t.Fatalf("stdout = %q, want one line", stdout)
	}
	var got map[string]string
	if err := json.Unmarshal([]byte(stdout), &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got["Authorization"] != "DeepflowRun "+fakeA {
		t.Fatalf("members = %v", got)
	}
}

func TestNoVariable(t *testing.T) {
	stdout, stderr, code := drive(t, nil, "PATH=/bin")
	requireRefused(t, stdout, stderr, code, 1)
}

func TestTwoVariables(t *testing.T) {
	stdout, stderr, code := drive(t, nil, varA+"="+fakeA, varB+"="+fakeB)
	requireRefused(t, stdout, stderr, code, 1, fakeA, fakeB)
}

func TestEmptyValue(t *testing.T) {
	stdout, stderr, code := drive(t, nil, varA+"=")
	requireRefused(t, stdout, stderr, code, 1)
}

func TestMalformedValue(t *testing.T) {
	for _, value := range []string{"two words", "line\nbreak", `quo"te`, "a=b", "=", "===", "caf\u00e9"} {
		stdout, stderr, code := drive(t, nil, varA+"="+value)
		requireRefused(t, stdout, stderr, code, 1, value)
	}
}

func TestArgumentsRefused(t *testing.T) {
	stdout, stderr, code := drive(t, []string{"extra"}, varA+"="+fakeA)
	requireRefused(t, stdout, stderr, code, 2, fakeA)
}

func TestSimilarNamesIgnored(t *testing.T) {
	stdout, stderr, code := drive(t, nil,
		"DEEPFLOW_RUN_TOKEN="+fakeB, "deepflow_run_token_x="+fakeB, "X_DEEPFLOW_RUN_TOKEN_Y="+fakeB, varA+"="+fakeA)
	if code != 0 || stderr != "" || !strings.Contains(stdout, fakeA) || strings.Contains(stdout, fakeB) {
		t.Fatalf("exit = %d, stdout = %q, stderr = %q", code, stdout, stderr)
	}
}

func TestNamesMatchAgent(t *testing.T) {
	if scheme != agent.RunScheme {
		t.Errorf("scheme = %q, agent has %q", scheme, agent.RunScheme)
	}
	if variablePrefix != agent.RunTokenVariablePrefix {
		t.Errorf("prefix = %q, agent has %q", variablePrefix, agent.RunTokenVariablePrefix)
	}
}

func TestProgramAsProcess(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	start := func(environ ...string) (string, string, int) {
		cmd := exec.Command(exe)
		cmd.Env = append([]string{asProgram + "=1"}, environ...)
		var out, errOut bytes.Buffer
		cmd.Stdout, cmd.Stderr = &out, &errOut
		code := 0
		if err := cmd.Run(); err != nil {
			var ee *exec.ExitError
			if !errors.As(err, &ee) {
				t.Fatal(err)
			}
			code = ee.ExitCode()
		}
		return out.String(), errOut.String(), code
	}
	stdout, stderr, code := start(varA + "=" + fakeA)
	if stdout != `{"Authorization":"DeepflowRun `+fakeA+"\"}\n" || stderr != "" || code != 0 {
		t.Errorf("one variable: %q %q %d", stdout, stderr, code)
	}
	stdout, stderr, code = start()
	requireRefused(t, stdout, stderr, code, 1)
}
