//go:build integration

package host

import (
	"context"
	"io"
	"net/netip"
	"os"
	"os/exec"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

const (
	serveDockerNetwork    = "dfservetest147"
	serveDockerDeployment = "dfservetest147"
	serveDockerSubnet     = "172.30.147.0/24"
	serveDockerGateway    = "172.30.147.1"
	serveDockerImage      = "busybox:1.37"
)

// serveDocker runs the docker command line and returns its combined output.
func serveDocker(ctx context.Context, args ...string) (string, error) {
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

// serveDockerRemove removes, by name, the networks and volumes a run of
// TestServeWithDocker creates; one that does not exist is skipped.
func serveDockerRemove(t *testing.T, cfg Config) {
	t.Helper()
	ctx := context.Background()
	for _, name := range []string{isolatedNetwork(serveDockerNetwork), serveDockerNetwork} {
		if out, err := serveDocker(ctx, "network", "rm", name); err != nil && !strings.Contains(out, "not found") {
			t.Errorf("removing the network %s: %v: %s", name, err, out)
		}
	}
	for _, source := range cfg.MountSources {
		name := "speed-" + serveDockerDeployment + "-src-" + source.Name
		if out, err := serveDocker(ctx, "volume", "rm", name); err != nil && !strings.Contains(out, "no such volume") {
			t.Errorf("removing the volume %s: %v: %s", name, err, out)
		}
	}
}

// TestServeWithDocker runs the production assembly with speed's Docker
// backend on a pre-created sandbox network, listening on its gateway: a
// container on the network reaches the sessions' listener and is refused
// without a token, and SIGTERM stops the service normally.
func TestServeWithDocker(t *testing.T) {
	if out, err := serveDocker(t.Context(), "version", "--format", "{{.Server.Version}}"); err != nil {
		t.Fatalf("docker is not reachable: %v: %s", err, out)
	}
	cfg := asmConfig(t)
	cfg.Network.SandboxNetwork = serveDockerNetwork
	cfg.Network.ListenAddress = netip.MustParseAddrPort(serveDockerGateway + ":0")
	cfg.Network.SandboxAddress = cfg.Network.ListenAddress
	cfg.Sandbox.Deployment = serveDockerDeployment
	cfg.Sandbox.DockerHost = ""
	serveDockerRemove(t, cfg)
	t.Cleanup(func() { serveDockerRemove(t, cfg) })
	if out, err := serveDocker(t.Context(), "network", "create", "--driver", "bridge",
		"--subnet", serveDockerSubnet, "--gateway", serveDockerGateway, serveDockerNetwork); err != nil {
		t.Fatalf("creating the network %s: %v: %s", serveDockerNetwork, err, out)
	}

	backend, err := dockerBackend()
	if err != nil {
		t.Fatal(err)
	}
	watch := newServeWatch()
	done := make(chan error, 1)
	go func() {
		done <- serve(context.Background(), cfg, backend, serveEntries(newAsmVerifier(), watch.entry()), io.Discard)
	}()
	var open serveOpened
	select {
	case open = <-watch.opened:
		if open.err != nil {
			t.Fatalf("the listeners-open signal came before the addresses were bound: %v", open.err)
		}
	case err = <-done:
		t.Fatalf("the service ended before the listeners opened: %v", err)
	case <-time.After(2 * time.Minute):
		t.Fatal("the listeners did not open")
	}

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	out, _ := serveDocker(ctx, "run", "--rm", "--network", serveDockerNetwork, serveDockerImage,
		"wget", "-S", "-T", "10", "-O", "-", "--header", "Content-Type: application/json",
		"--post-data", "{}", "http://"+open.sessions+mcpServerPath)
	if !strings.Contains(out, "401") {
		t.Errorf("POST %s from a container on %s without a token: %s; want 401", mcpServerPath, serveDockerNetwork, out)
	}

	if err = syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err = <-done:
		if err != nil {
			t.Fatalf("serve after SIGTERM: %v", err)
		}
	case <-time.After(2 * time.Minute):
		t.Fatal("the service did not stop after SIGTERM")
	}
	if got := asmKinds(t, cfg); !slices.Equal(got, []string{string(LifecycleStart), string(LifecycleStop)}) {
		t.Errorf("lifecycle rows %v, want start and stop", got)
	}
	asmHealthy(t, cfg)
}
