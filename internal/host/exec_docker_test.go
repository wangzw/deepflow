//go:build integration

package host

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"os"
	osexec "os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/credential/delivery"
	credsandbox "github.com/vislake/speed/pkg/credential/sandbox"
	"github.com/vislake/speed/pkg/sandbox"
	"github.com/vislake/speed/pkg/tenant"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/agent"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/externaltest"
)

const (
	// execDockerPrefix starts the deployment name of every test of exec on
	// Docker; each Docker object such a test makes holds that name.
	execDockerPrefix = "dfexectest40"
	execDockerImage  = "docker.io/library/busybox:1.37"
	execDockerAgent  = "exec-docker"
	execDockerOrigin = "host-exec-docker-test"
	// execDockerValueKind is speed's kind of a credential with free-form fields.
	execDockerValueKind = "static"
)

// execDockerForges are the forges external's stand-in lists, each with a CLI
// of its own.
var execDockerForges = []external.Forge{
	{URL: "https://forge-a.example", CLI: external.ForgeCLI{Name: "gh", TokenEnv: "GH_TOKEN"}},
	{URL: "https://forge-b.example", CLI: external.ForgeCLI{Name: "glab", TokenEnv: "GITLAB_TOKEN"}},
}

// execDocker is one test of exec on the host's Docker daemon: a configuration
// whose Docker objects hold a fresh deployment name, with speed's supervisor
// and credential helper built for the daemon's architecture, an SSH agent and
// a known_hosts file, and external's stand-in with one project and the
// forges of execDockerForges.
type execDocker struct {
	cfg      Config
	external *externaltest.Fake
	project  ids.ProjectID
	// root is the project's root, which is also a mount source.
	root string
}

func newExecDocker(t *testing.T) *execDocker {
	t.Helper()
	info, err := serveDocker(t.Context(), "info", "--format", "{{.Architecture}}")
	if err != nil {
		t.Fatalf("docker is not reachable: %v: %s", err, info)
	}
	arch := map[string]string{"aarch64": "arm64", "x86_64": "amd64"}[info]
	if arch == "" {
		t.Fatalf("the Docker daemon runs on %q, neither amd64 nor arm64", info)
	}
	cfg := asmConfig(t)
	deployment := execDockerPrefix + "-" + execDockerHex(t, 4)
	t.Cleanup(func() { execDockerRemove(t, deployment) })
	programs := t.TempDir()
	cfg.Sandbox.Deployment = deployment
	cfg.Sandbox.DockerHost = ""
	cfg.Sandbox.AllowedImages = []string{execDockerImage}
	cfg.Sandbox.Supervisors = map[string]string{arch: execDockerBuild(t, programs, arch, "github.com/vislake/speed/pkg/sandbox/supervisor")}
	cfg.Sandbox.Helpers = map[string]string{arch: execDockerBuild(t, programs, arch, "github.com/vislake/speed/pkg/credential/helper")}
	cfg.Network.SandboxNetwork = deployment + "-net"
	socket, hostKey := execDockerServeAgent(t, t.TempDir())
	cfg.Paths.SSHAgent = &SSHAgent{Name: execDockerAgent, Socket: socket}
	if err = os.WriteFile(cfg.Paths.KnownHosts, []byte("forge-a.example "+hostKey), 0o600); err != nil {
		t.Fatal(err)
	}

	d := &execDocker{cfg: cfg, external: externaltest.New(), project: ids.New[ids.ProjectID](), root: cfg.Paths.ProjectRoots["web"]}
	d.external.AddProject(external.Project{ID: d.project, Name: "web", Root: d.root, DefaultBranch: "main"},
		execDockerForges[0].URL+"/team/web.git")
	d.external.SetForges(execDockerForges)
	return d
}

func execDockerHex(t *testing.T, n int) string {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b)
}

// execDockerBuild builds the Go program pkg for linux/arch into dir and
// returns its path.
func execDockerBuild(t *testing.T, dir, arch, pkg string) string {
	t.Helper()
	out := filepath.Join(dir, path.Base(pkg))
	build := osexec.CommandContext(t.Context(), "go", "build", "-o", out, pkg)
	build.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS=linux", "GOARCH="+arch)
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("building %s for linux/%s: %v\n%s", pkg, arch, err, output)
	}
	return out
}

// execDockerServeAgent serves an SSH agent holding one new ed25519 key on a
// socket in dir until the test ends. It returns the path that reaches the
// socket and a known_hosts key field of the key. A socket path is limited to
// 107 bytes, which a test directory under a long TMPDIR passes, so the path
// goes through dir's descriptor in /proc/self/fd.
func execDockerServeAgent(t *testing.T, dir string) (socket, hostKey string) {
	t.Helper()
	d, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	socket = fmt.Sprintf("/proc/self/fd/%d/agent.sock", d.Fd())
	ln, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("listening on the SSH agent's socket: %v", err)
	}
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	keyring := agent.NewKeyring()
	if err = keyring.Add(agent.AddedKey{PrivateKey: key}); err != nil {
		t.Fatal(err)
	}
	sshPub, err := ssh.NewPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			conn, acceptErr := ln.Accept()
			if acceptErr != nil {
				return
			}
			go func() {
				defer func() { _ = conn.Close() }()
				_ = agent.ServeAgent(keyring, conn)
			}()
		}
	})
	t.Cleanup(func() {
		_ = ln.Close()
		wg.Wait()
	})
	return socket, string(ssh.MarshalAuthorizedKey(sshPub))
}

// execDockerLeftovers returns the docker command that removes each container,
// volume and network whose name holds deployment, in that order.
func execDockerLeftovers(ctx context.Context, deployment string) ([][]string, error) {
	var found [][]string
	for _, kind := range [][2][]string{
		{{"ps", "-a", "--format", "{{.Names}}", "--filter", "name=" + deployment}, {"rm", "-f", "-v"}},
		{{"volume", "ls", "--format", "{{.Name}}", "--filter", "name=" + deployment}, {"volume", "rm", "-f"}},
		{{"network", "ls", "--format", "{{.Name}}", "--filter", "name=" + deployment}, {"network", "rm"}},
	} {
		out, err := serveDocker(ctx, kind[0]...)
		if err != nil {
			return nil, fmt.Errorf("docker %s: %w: %s", strings.Join(kind[0], " "), err, out)
		}
		for _, name := range strings.Fields(out) {
			found = append(found, slices.Concat(kind[1], []string{name}))
		}
	}
	return found, nil
}

// execDockerRemove removes the Docker objects whose names hold deployment and
// fails the test when any remains.
func execDockerRemove(t *testing.T, deployment string) {
	t.Helper()
	ctx := context.WithoutCancel(t.Context())
	found, err := execDockerLeftovers(ctx, deployment)
	for _, remove := range found {
		if out, rmErr := serveDocker(ctx, remove...); rmErr != nil {
			t.Errorf("docker %s: %v: %s", strings.Join(remove, " "), rmErr, out)
		}
	}
	if left, listErr := execDockerLeftovers(ctx, deployment); err != nil || listErr != nil || len(left) > 0 {
		t.Errorf("Docker objects of %s remain: %v (listing: %v, %v)", deployment, left, err, listErr)
	}
}

// execDockerRun is one running assembly of an execDocker: the capabilities the
// tests call and a context in the single tenant.
type execDockerRun struct {
	ctx        context.Context
	sandboxes  exec.Sandboxes
	commands   exec.Commands
	backend    sandbox.Sandboxes
	creds      credential.Credentials
	deliveries delivery.Deliveries
	// stop stops the assembly; later calls do nothing.
	stop func()
}

// start drives host's assembly of d's configuration to Start, with speed's
// Docker backend, the production wiring list with external's entry replaced
// by one that provides its projects and materials from d's stand-in, and
// keeps it there until stop is called or the test ends.
func (d *execDocker) start(t *testing.T) *execDockerRun {
	t.Helper()
	backend, err := dockerBackend()
	if err != nil {
		t.Fatal(err)
	}
	ext := asmEntry(external.ModuleName, core.Module{
		Name: "asmtest.exec-docker-external",
		Provides: []core.Provision{
			{Token: (*external.Projects)(nil)},
			{Token: (*external.Materials)(nil)},
			{Token: (*external.Observations)(nil)},
			{Token: (*external.Issues)(nil)},
			{Token: (*external.Checks)(nil)},
			{Token: (*external.Branches)(nil)},
		},
		New: func(context.Context, *core.Registry) (any, error) { return d.external, nil },
	})
	entries := asmStubs(append(append(
		slices.DeleteFunc(asmProduction(), func(e wiringEntry) bool { return e.module == external.ModuleName }),
		asmVerifierWiring(newAsmVerifier()), asmToolWiring()), ext))
	a, err := newAssembly(t.Context(), d.cfg, backend, entries, io.Discard)
	if err != nil {
		t.Fatalf("building the assembly: %v", err)
	}
	run := &execDockerRun{}
	started, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var driveErr error
	go func() {
		defer close(finished)
		driveErr = a.drive(context.Background(), core.StageStart, func(_ context.Context, reg *core.Registry) error {
			if resolveErr := run.resolve(t.Context(), reg); resolveErr != nil {
				return resolveErr
			}
			close(started)
			<-release
			a.markStopping()
			return nil
		})
	}()
	run.stop = sync.OnceFunc(func() {
		close(release)
		select {
		case <-finished:
			if driveErr != nil && !t.Failed() {
				t.Errorf("stopping the assembly: %v", driveErr)
			}
		case <-time.After(2 * time.Minute):
			t.Error("the assembly did not stop within 2 minutes")
		}
	})
	t.Cleanup(run.stop)
	select {
	case <-started:
	case <-finished:
		t.Fatalf("starting the assembly: %v", driveErr)
	case <-time.After(3 * time.Minute):
		t.Fatal("the assembly did not start within 3 minutes")
	}
	return run
}

func (r *execDockerRun) resolve(base context.Context, reg *core.Registry) error {
	var errs []error
	keep := func(err error) { errs = append(errs, err) }
	var err error
	r.sandboxes, err = core.Resolve[exec.Sandboxes](reg)
	keep(err)
	r.commands, err = core.Resolve[exec.Commands](reg)
	keep(err)
	r.backend, err = core.Resolve[sandbox.Sandboxes](reg)
	keep(err)
	r.creds, err = core.Resolve[credential.Credentials](reg)
	keep(err)
	r.deliveries, err = core.Resolve[delivery.Deliveries](reg)
	keep(err)
	roster, err := core.Resolve[tenant.Catalog](reg)
	keep(err)
	if err = errors.Join(errs...); err != nil {
		return err
	}
	r.ctx, err = roster.Enter(base, singleTenantID)
	return err
}

// registerTokens registers a token credential for each forge in speed's
// credential module and has external's stand-in name it as the forge's; it
// returns the credential IDs in forge order.
func (r *execDockerRun) registerTokens(t *testing.T, d *execDocker) []string {
	t.Helper()
	var out []string
	for i, f := range execDockerForges {
		c, err := r.creds.Create(r.ctx, credential.Spec{
			Name: fmt.Sprintf("exec-docker-forge-%d", i),
			Kind: execDockerValueKind,
			Fields: map[string][]byte{
				external.CredentialFieldUsername: []byte("x-access-token"),
				external.CredentialFieldPassword: []byte(execDockerHex(t, 16)),
			},
		})
		if err != nil {
			t.Fatalf("registering the token credential of %s: %v", f.URL, err)
		}
		d.external.SetForgeCredential(f.URL, c.ID, nil)
		out = append(out, c.ID)
	}
	return out
}

// create creates the project's dedicated sandbox with the project's root
// mounted and returns its id.
func (r *execDockerRun) create(t *testing.T, d *execDocker) ids.SandboxID {
	t.Helper()
	ctx, cancel := context.WithTimeout(r.ctx, 5*time.Minute)
	defer cancel()
	id, err := r.sandboxes.Create(ctx, exec.CreateRequest{
		Key:         "host-exec-docker-dedicated",
		Project:     d.project,
		Kind:        exec.KindDedicated,
		Declaration: exec.Declaration{Image: execDockerImage, Mounts: []exec.Mount{{HostPath: d.root}}},
	})
	if err != nil {
		t.Fatalf("creating the project's dedicated sandbox: %v", err)
	}
	return id
}

// listed returns the project's only sandbox as the sandbox module has it.
func (r *execDockerRun) listed(t *testing.T, d *execDocker) exec.ListedSandbox {
	t.Helper()
	listed, err := r.sandboxes.List(r.ctx, exec.ListQuery{Project: d.project})
	if err != nil || len(listed) != 1 || listed[0].Record != exec.RecordValid {
		t.Fatalf("listing the project's sandboxes: %+v, %v; want one with a valid record", listed, err)
	}
	return listed[0]
}

// write writes data to the command's standard input and fails the test unless
// it is written.
func (r *execDockerRun) write(t *testing.T, id ids.CommandID, data string) {
	t.Helper()
	if outcome, err := r.commands.WriteStdin(r.ctx, id, []byte(data)); outcome != exec.Written || err != nil {
		t.Fatalf("writing %q to standard input: %s, %v; want it written", data, outcome, err)
	}
}

// output follows the command's saved standard output until the command has
// finished and returns it; a gap fails the test.
func (r *execDockerRun) output(t *testing.T, id ids.CommandID) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(r.ctx, 2*time.Minute)
	defer cancel()
	reader, err := r.commands.ReadOutput(ctx, id, exec.Stdout, 0, true)
	if err != nil {
		t.Fatalf("opening the standard output: %v", err)
	}
	defer func() { _ = reader.Close() }()
	var out []byte
	for {
		item, err := reader.Next(ctx)
		switch {
		case errors.Is(err, io.EOF):
			return string(out)
		case err != nil:
			t.Fatalf("following the standard output after %q: %v", out, err)
		case item.Gap != nil:
			t.Fatalf("the standard output has a gap %+v after %q", *item.Gap, out)
		}
		out = append(out, item.Chunk.Data...)
	}
}

// TestExecStdinAfterRestartWithDocker checks that a command started before the
// service stopped reads what is written to its standard input after the
// service started again: the command echoes a line written before the restart
// and one written after, in order, and exits 0 once standard input is closed.
func TestExecStdinAfterRestartWithDocker(t *testing.T) {
	d := newExecDocker(t)
	run := d.start(t)
	run.registerTokens(t, d)
	run.create(t, d)
	started, err := run.commands.Start(run.ctx, exec.StartRequest{
		Sandbox:   exec.DedicatedOf(d.project),
		Key:       "host-exec-docker-echo",
		Origin:    execDockerOrigin,
		Argv:      []string{"/bin/sh", "-c", `while IFS= read -r line; do printf '%s\n' "$line"; done`},
		Dir:       d.root,
		KeepStdin: true,
	})
	if err != nil || started.Unknown || started.State != exec.CommandRunning {
		t.Fatalf("starting the echo command: %+v, %v; want it running", started, err)
	}
	run.write(t, started.ID, "before the restart\n")
	run.stop()

	run = d.start(t)
	run.write(t, started.ID, "after the restart\n")
	if err = run.commands.CloseStdin(run.ctx, started.ID); err != nil {
		t.Fatalf("closing standard input after the restart: %v", err)
	}
	if got, want := run.output(t, started.ID), "before the restart\nafter the restart\n"; got != want {
		t.Errorf("standard output %q, want %q", got, want)
	}
	info, err := run.commands.Get(run.ctx, started.ID)
	if err != nil || info.State != exec.CommandFinished || info.Reason != exec.EndExited || info.ExitCode == nil || *info.ExitCode != 0 {
		t.Errorf("the echo command: %+v, %v; want it exited with 0", info, err)
	}
	run.stop()
	asmHealthy(t, d.cfg)
}

// TestExecDeliveryWithDocker checks that the delivery plan exec builds for a
// sandbox, with two forges' tokens, the signing helper of the SSH agent and
// the known_hosts file, is accepted and delivered in full by speed's
// credential delivery, and that exec recorded the plan with both forges'
// token credentials.
func TestExecDeliveryWithDocker(t *testing.T) {
	d := newExecDocker(t)
	run := d.start(t)
	tokens := run.registerTokens(t, d)
	run.create(t, d)
	env := delivery.Environment{Kind: credsandbox.Kind, ID: run.listed(t, d).BackendID}
	status, err := run.deliveries.Status(run.ctx, env)
	if err != nil {
		t.Fatalf("reading the delivery status: %v", err)
	}
	helpers := map[string]int{}
	var routes, files []string
	for _, it := range status.Items {
		placed := ""
		switch {
		case it.Item.Helper != nil:
			placed = it.Item.Helper.Path
			helpers[it.Item.Helper.Protocol]++
			if it.Item.Helper.Protocol == "git-credential" {
				for _, route := range it.Item.Helper.Routes {
					routes = append(routes, route.Host)
				}
			}
		case it.Item.File != nil:
			placed = it.Item.File.Path
			files = append(files, placed)
		default:
			continue
		}
		if !it.Delivered {
			t.Errorf("%s is not delivered: %q", placed, it.Reason)
		}
	}
	if want := map[string]int{"git-credential": 1, "plain": 2, "ssh-agent": 1}; !maps.Equal(helpers, want) {
		t.Errorf("helpers by protocol %v, want %v", helpers, want)
	}
	if slices.Sort(routes); !slices.Equal(routes, []string{"forge-a.example", "forge-b.example"}) {
		t.Errorf("git credential routes %v, want one per forge", routes)
	}
	if len(files) != 2 {
		t.Errorf("files %v, want known_hosts and the CLI wrapper's configuration", files)
	}
	run.stop()

	plans := dbQuery(t, asmDatabase(d.cfg), "SELECT CAST(plan AS TEXT) FROM exec_sandboxes")
	var record struct {
		Aliases map[string]string `json:"aliases"`
	}
	if len(plans) != 1 || json.Unmarshal([]byte(plans[0]), &record) != nil {
		t.Fatalf("recorded plans %q, want one", plans)
	}
	for i, id := range tokens {
		if !slices.Contains(slices.Collect(maps.Values(record.Aliases)), id) {
			t.Errorf("the recorded plan's credentials %v lack %s's token credential %s", record.Aliases, execDockerForges[i].URL, id)
		}
	}
	asmHealthy(t, d.cfg)
}

// TestExecSuspendAfterSignerEndedWithDocker checks that exec suspends a
// sandbox whose signing helper speed has already ended.
func TestExecSuspendAfterSignerEndedWithDocker(t *testing.T) {
	d := newExecDocker(t)
	run := d.start(t)
	run.registerTokens(t, d)
	id := run.create(t, d)
	ctx, cancel := context.WithTimeout(run.ctx, 2*time.Minute)
	defer cancel()
	commands, err := run.backend.Commands(ctx, run.listed(t, d).BackendID, sandbox.CommandQuery{})
	if err != nil || len(commands) != 1 || commands[0].State != sandbox.CommandRunning {
		t.Fatalf("the backend sandbox's commands: %+v, %v; want the signing helper alone, running", commands, err)
	}
	signer := commands[0].ID
	if err = run.backend.Cancel(ctx, signer); err != nil {
		t.Fatalf("cancelling the signing helper through speed: %v", err)
	}
	followed, err := run.backend.Output(ctx, signer, sandbox.OutputQuery{Stream: sandbox.Stdout, Follow: true})
	if err != nil {
		t.Fatalf("following the signing helper: %v", err)
	}
	_, err = io.Copy(io.Discard, followed)
	_ = followed.Close()
	if err != nil {
		t.Fatalf("following the signing helper to its end: %v", err)
	}
	if c, cerr := run.backend.Command(ctx, signer); cerr != nil || c.State != sandbox.CommandFinished {
		t.Fatalf("the signing helper after following it to its end: %+v, %v; want it finished", c, cerr)
	}

	if err = run.sandboxes.Suspend(ctx, exec.ByID(id)); err != nil {
		t.Fatalf("suspending the sandbox after its signing helper ended: %v", err)
	}
	if got := run.listed(t, d).State; got != exec.SandboxSuspended {
		t.Errorf("the sandbox is %s after Suspend, want %s", got, exec.SandboxSuspended)
	}
	run.stop()
	asmHealthy(t, d.cfg)
}
