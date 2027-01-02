//go:build integration

package tools_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	osexec "os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/config"
	jsonformat "github.com/vislake/speed/pkg/config/format/json"
	filesource "github.com/vislake/speed/pkg/config/source/file"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db/sqlite"
	"github.com/vislake/speed/pkg/event/memory"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/sandbox"
	"github.com/vislake/speed/pkg/sandbox/docker"
	"github.com/vislake/speed/pkg/sandbox/manager"
	"github.com/vislake/speed/pkg/settings"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"golang.org/x/crypto/ssh"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/tools"
)

const (
	debianImage = "docker.io/library/debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979"
	// alpineImage is the Alpine image tools/bundle.sh builds in.
	alpineImage   = "docker.io/library/alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f"
	programSource = "programs"
	// e2eCommit is the commit the HTTPS git server advertises for HEAD and refs/heads/main.
	e2eCommit = "0123456789abcdef0123456789abcdef01234567"
	gitUser   = "deepflow-e2e"
)

// harness is one run of the test: speed's sandbox.manager and sandbox.docker on the host's Docker
// daemon, the copied bundle as a mount source, the test images, and an HTTPS git server and an SSH
// server on the gateway of the sandbox network. Every Docker object it makes has a name that holds
// prefix.
type harness struct {
	prefix    string
	user      sandbox.User
	images    map[string]string
	sandboxes sandbox.Sandboxes
	// ctx belongs to the test's tenant.
	ctx         context.Context
	httpsURL    string
	gitPassword string
	sshURL      string
	knownHosts  string
}

// result is what a finished command left.
type result struct {
	stdout, stderr string
	exit           int
}

// must returns a function that gives v, or fails its test when err is not nil.
func must[T any](v T, err error) func(*testing.T) T {
	return func(t *testing.T) T {
		t.Helper()
		noErr(t, err)
		return v
	}
}

func noErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func newHarness(t *testing.T, bundle string) *harness {
	t.Helper()
	h := &harness{
		prefix: "deepflow-e2e-" + randomHex(t, 8),
		user:   sandbox.User{UID: uint32(os.Getuid()), GID: uint32(os.Getgid())},
	}
	dir := t.TempDir()
	arch := map[string]string{"aarch64": "arm64", "x86_64": "amd64"}[strings.TrimSpace(must(dockerCLI(t.Context(), nil, "info", "--format", "{{.Architecture}}"))(t))]
	if arch == "" {
		t.Fatal("the Docker daemon runs neither on amd64 nor on arm64")
	}
	supervisor := filepath.Join(dir, "supervisor")
	build := osexec.CommandContext(t.Context(), "go", "build", "-o", supervisor, "github.com/vislake/speed/pkg/sandbox/supervisor")
	build.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS=linux", "GOARCH="+arch)
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("building the supervisor for linux/%s: %v\n%s", arch, err, output)
	}
	programs := filepath.Join(dir, programSource)
	if err := os.CopyFS(programs, os.DirFS(bundle)); err != nil {
		t.Fatalf("copying the bundle %s: %v", bundle, err)
	}
	inspector := "#!/bin/sh\nprintf 'args=%s\\n' \"$*\"\nprintf '%s' \"$GH_TOKEN\" | sha256sum\n"
	noErr(t, os.WriteFile(filepath.Join(programs, "libexec", "gh"), []byte(inspector), 0o755))

	t.Cleanup(func() { h.removeLeftovers(t) })
	h.makeImages(t, dir)
	h.open(t, dir, arch, supervisor, programs)
	gateways := strings.Fields(must(dockerCLI(t.Context(), nil, "network", "inspect", "--format", "{{range .IPAM.Config}}{{.Gateway}} {{end}}", h.prefix+"-net"))(t))
	i := slices.IndexFunc(gateways, func(g string) bool { ip := net.ParseIP(g); return ip != nil && ip.To4() != nil })
	if i < 0 {
		t.Fatalf("the network %s-net has no IPv4 gateway: %q", h.prefix, gateways)
	}
	gateway := gateways[i]
	h.startHTTPS(t, gateway, filepath.Join(programs, "etc", "ca-certificates.crt"))
	h.startSSH(t, gateway)
	return h
}

func randomHex(t *testing.T, n int) string {
	t.Helper()
	raw := make([]byte, n)
	must(rand.Read(raw))(t)
	return hex.EncodeToString(raw)
}

func dockerCLI(ctx context.Context, stdin io.Reader, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	cmd := osexec.CommandContext(ctx, "docker", args...)
	cmd.Stdin = stdin
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("docker %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return stdout.String(), nil
}

// makeImages makes the empty image and the Alpine image with a regular file at
// /usr/local/bin/git, and records the complete reference of every test image.
func (h *harness) makeImages(t *testing.T, dir string) {
	t.Helper()
	empty, taken := h.prefix+"-empty:test", h.prefix+"-usrlocalgit:test"
	must(dockerCLI(t.Context(), bytes.NewReader(make([]byte, 1024)), "import", "-", empty))(t)
	file := filepath.Join(dir, "git")
	noErr(t, os.WriteFile(file, []byte("#!/bin/sh\n"), 0o755))
	maker := h.prefix + "-maker"
	must(dockerCLI(t.Context(), nil, "create", "--name", maker, alpineImage, "/nonexistent"))(t)
	defer func() { _, _ = dockerCLI(context.WithoutCancel(t.Context()), nil, "rm", "-f", maker) }()
	must(dockerCLI(t.Context(), nil, "cp", file, maker+":"+sandbox.LinkDir+"/git"))(t)
	must(dockerCLI(t.Context(), nil, "commit", maker, taken))(t)
	h.images = map[string]string{
		"debian": debianImage, "alpine": alpineImage,
		"empty": "docker.io/library/" + empty, "usrlocalgit": "docker.io/library/" + taken,
	}
}

// leftovers maps the docker command that removes one object to the containers, volumes and
// networks whose name holds the run's prefix and the images whose name starts with it.
func (h *harness) leftovers(ctx context.Context) ([][]string, error) {
	var found [][]string
	for _, kind := range [][2][]string{
		{{"ps", "-a", "--format", "{{.Names}}", "--filter", "name=" + h.prefix}, {"rm", "-f", "-v"}},
		{{"volume", "ls", "--format", "{{.Name}}", "--filter", "name=" + h.prefix}, {"volume", "rm", "-f"}},
		{{"network", "ls", "--format", "{{.Name}}", "--filter", "name=" + h.prefix}, {"network", "rm"}},
		{{"image", "ls", "--format", "{{.Repository}}:{{.Tag}}", "--filter", "reference=" + h.prefix + "-*"}, {"image", "rm"}},
	} {
		out, err := dockerCLI(ctx, nil, kind[0]...)
		if err != nil {
			return nil, err
		}
		for _, name := range strings.Fields(out) {
			found = append(found, slices.Concat(kind[1], []string{name}))
		}
	}
	return found, nil
}

func (h *harness) removeLeftovers(t *testing.T) {
	t.Helper()
	ctx := context.WithoutCancel(t.Context())
	found, err := h.leftovers(ctx)
	for _, remove := range found {
		if _, rmErr := dockerCLI(ctx, nil, remove...); rmErr != nil {
			t.Errorf("removing a Docker object of the run: %v", rmErr)
		}
	}
	if left, listErr := h.leftovers(ctx); err != nil || listErr != nil || len(left) > 0 {
		t.Errorf("Docker objects of the run %s remain: %v (listing: %v, %v)", h.prefix, left, err, listErr)
	}
}

// open starts the registry and enters the test's tenant. The registry stops when the test ends,
// before removeLeftovers removes the containers of its sandboxes.
func (h *harness) open(t *testing.T, dir, arch, supervisor, programs string) {
	t.Helper()
	logFile, locator := filepath.Join(dir, "log.json"), filepath.Join(dir, "config.json")
	sqliteSettings := dbtest.Settings(filepath.Join(dir, "sandbox.db") + "?_busy_timeout=30000")
	sqliteSettings["encryption-key"] = "deepflow-e2e-bundled-tools-root-key"
	body := must(json.Marshal(map[string]any{
		"db":  map[string]any{"sqlite": sqliteSettings},
		"log": map[string]any{"outputs": []any{map[string]any{"to": "file", "format": "json", "path": logFile}}},
		"sandbox": map[string]any{
			"manager": map[string]any{
				"images":             slices.Sorted(maps.Values(h.images)),
				"reconcile-interval": "1s",
				"supervisor":         map[string]string{arch: supervisor},
			},
			"docker": map[string]any{
				"host": os.Getenv("DOCKER_HOST"), "deployment": h.prefix,
				"mount-sources": map[string]string{programSource: programs},
				"network":       h.prefix + "-net", "isolated-network": h.prefix + "-iso", "isolation": true, "pull": "missing",
			},
		},
	}))(t)
	noErr(t, os.WriteFile(locator, body, 0o600))
	dockerModule, ok := core.ProcessRegistry.Lookup(docker.ModuleName)
	if !ok {
		t.Fatalf("the process registry holds no %s module", docker.ModuleName)
	}
	modules := []core.Module{
		sqlite.Module(), log.Module(), catalog.Module(), memory.Module(), settings.Module(), manager.Module(), dockerModule,
	}
	loading, reg := core.New(), core.New()
	loading.Register(jsonformat.Module())
	loading.Register(filesource.Module())
	loading.Register(core.Module{Name: "host", Resources: []any{config.HostIdentity{
		Prefix: "DEEPFLOWE2E", DefaultLocator: (&url.URL{Scheme: "file", Path: locator}).String(),
	}}})
	reg.Register(config.Module())
	names := make([]string, 0, len(modules))
	for _, m := range modules {
		loading.Register(m)
		reg.Register(m)
		names = append(names, m.Name)
	}
	reg.Supply(must(config.LoadWith(t.Context(), loading, nil, config.LoadOptions{Stderr: io.Discard}))(t), config.ModuleName)

	var roster tenant.Catalog
	var driveErr error
	started, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(finished)
		driveErr = reg.Drive(context.Background(), core.Drive{
			Depth: core.StageStart, Participants: names,
			Action: func(_ context.Context, reg *core.Registry) error {
				var err error
				if h.sandboxes, err = core.Resolve[sandbox.Sandboxes](reg); err == nil {
					roster, err = core.Resolve[tenant.Catalog](reg)
				}
				if err != nil {
					return err
				}
				close(started)
				<-release
				return nil
			},
		})
	}()
	t.Cleanup(func() {
		close(release)
		select {
		case <-finished:
			if driveErr != nil && !t.Failed() {
				t.Errorf("stopping the registry: %v", driveErr)
			}
		case <-time.After(2 * time.Minute):
			t.Error("the registry did not stop within 2 minutes")
		}
		if data, err := os.ReadFile(logFile); err == nil && t.Failed() {
			lines := strings.Split(strings.TrimSpace(string(data)), "\n")
			t.Logf("last lines of the sandbox log:\n%s", strings.Join(lines[max(0, len(lines)-40):], "\n"))
		}
	})
	select {
	case <-started:
	case <-finished:
		t.Fatalf("starting the registry: %v", driveErr)
	case <-time.After(3 * time.Minute):
		t.Fatal("the registry did not start within 3 minutes")
	}
	noErr(t, roster.Create(t.Context(), tenant.Tenant{ID: "e2e", Name: "e2e", Status: tenant.StatusActive}))
	h.ctx = must(roster.Enter(context.Background(), "e2e"))(t)
}

// startHTTPS appends a fresh CA to caFile and serves, with a certificate of that CA for gateway,
// the ref advertisement of git's smart HTTP protocol for /public.git, and for /private.git only
// with the basic credentials gitUser and h.gitPassword.
func (h *harness) startHTTPS(t *testing.T, gateway, caFile string) {
	t.Helper()
	caKey := must(ecdsa.GenerateKey(elliptic.P256(), rand.Reader))(t)
	caTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "deepflow e2e CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caDER := must(x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey))(t)
	ca := must(x509.ParseCertificate(caDER))(t)
	f := must(os.OpenFile(caFile, os.O_APPEND|os.O_WRONLY, 0))(t)
	defer func() { _ = f.Close() }()
	must(f.Write(append([]byte("\n"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})...)))(t)

	key := must(ecdsa.GenerateKey(elliptic.P256(), rand.Reader))(t)
	der := must(x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: gateway},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses: []net.IP{net.ParseIP(gateway)},
	}, ca, &key.PublicKey, caKey))(t)
	h.gitPassword = randomHex(t, 16)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(h.serveGit))
	_ = srv.Listener.Close()
	srv.Listener = must(net.Listen("tcp", net.JoinHostPort(gateway, "0")))(t)
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}, MinVersion: tls.VersionTLS12}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	h.httpsURL = srv.URL
}

func (h *harness) serveGit(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Get("service") != "git-upload-pack" {
		http.NotFound(w, r)
		return
	}
	switch r.URL.Path {
	case "/public.git/info/refs":
	case "/private.git/info/refs":
		if user, password, ok := r.BasicAuth(); !ok || user != gitUser || password != h.gitPassword {
			w.Header().Set("WWW-Authenticate", `Basic realm="e2e"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
	default:
		http.NotFound(w, r)
		return
	}
	pkt := func(s string) string { return fmt.Sprintf("%04x%s", len(s)+4, s) }
	w.Header().Set("Content-Type", "application/x-git-upload-pack-advertisement")
	_, _ = io.WriteString(w, pkt("# service=git-upload-pack\n")+"0000"+
		pkt(e2eCommit+" HEAD\x00symref=HEAD:refs/heads/main\n")+pkt(e2eCommit+" refs/heads/main\n")+"0000")
}

// startSSH serves SSH with a fresh host key and refuses every public key.
func (h *harness) startSSH(t *testing.T, gateway string) {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	noErr(t, err)
	signer := must(ssh.NewSignerFromKey(key))(t)
	cfg := &ssh.ServerConfig{PublicKeyCallback: func(ssh.ConnMetadata, ssh.PublicKey) (*ssh.Permissions, error) {
		return nil, errors.New("no public key is accepted")
	}}
	cfg.AddHostKey(signer)
	ln := must(net.Listen("tcp", net.JoinHostPort(gateway, "0")))(t)
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			conn, acceptErr := ln.Accept()
			if acceptErr != nil {
				return
			}
			wg.Go(func() {
				defer func() { _ = conn.Close() }()
				_ = conn.SetDeadline(time.Now().Add(time.Minute))
				if sc, _, _, handshakeErr := ssh.NewServerConn(conn, cfg); handshakeErr == nil {
					_ = sc.Close()
				}
			})
		}
	})
	t.Cleanup(func() {
		_ = ln.Close()
		wg.Wait()
	})
	host, port, err := net.SplitHostPort(ln.Addr().String())
	noErr(t, err)
	h.sshURL = "ssh://git@" + ln.Addr().String() + "/repo.git"
	h.knownHosts = fmt.Sprintf("[%s]:%s %s", host, port, ssh.MarshalAuthorizedKey(signer.PublicKey()))
}

// create creates a sandbox from image with the copied bundle mounted at exec.ProgramDir and the
// preparation tl declares.
func (h *harness) create(t *testing.T, tl *tools.Tools, image string) (string, error) {
	t.Helper()
	d := sandbox.Declaration{
		Image: image, User: h.user,
		Mounts: []sandbox.Mount{{Source: programSource, Target: exec.ProgramDir, ReadOnly: true}},
	}
	noErr(t, tl.Declare(&d))
	ctx, cancel := context.WithTimeout(h.ctx, 5*time.Minute)
	defer cancel()
	sbx, err := h.sandboxes.Create(ctx, d)
	return sbx.ID, err
}

func (h *harness) write(t *testing.T, id, path, content string, mode os.FileMode) {
	t.Helper()
	ctx, cancel := context.WithTimeout(h.ctx, time.Minute)
	defer cancel()
	opts := sandbox.WriteOptions{Mode: mode, Parents: true}
	if err := h.sandboxes.WriteFile(ctx, id, path, strings.NewReader(content), int64(len(content)), opts); err != nil {
		t.Fatalf("writing %s into the sandbox: %v", path, err)
	}
}

// run runs argv with env in the sandbox id and returns its output once it has exited.
func (h *harness) run(t *testing.T, id string, env map[string]string, argv ...string) result {
	t.Helper()
	ctx, cancel := context.WithTimeout(h.ctx, 2*time.Minute)
	defer cancel()
	c, err := h.sandboxes.Run(ctx, id, sandbox.CommandSpec{Argv: argv, Env: env})
	if err != nil {
		t.Fatalf("running %q: %v", argv, err)
	}
	var r result
	for stream, out := range map[sandbox.Stream]*string{sandbox.Stdout: &r.stdout, sandbox.Stderr: &r.stderr} {
		reader, openErr := h.sandboxes.Output(ctx, c.ID, sandbox.OutputQuery{Stream: stream, Follow: true})
		if openErr != nil {
			t.Fatalf("opening the %s of %q: %v", stream, argv, openErr)
		}
		data, readErr := io.ReadAll(reader)
		_ = reader.Close()
		if readErr != nil {
			t.Fatalf("reading the %s of %q: %v", stream, argv, readErr)
		}
		*out = string(data)
	}
	for c.State != sandbox.CommandFinished {
		time.Sleep(100 * time.Millisecond)
		if c, err = h.sandboxes.Command(ctx, c.ID); err != nil {
			t.Fatalf("querying the command %q: %v", argv, err)
		}
	}
	if c.Reason != sandbox.ReasonExited {
		t.Fatalf("the command %q ended with %s; standard error: %q", argv, c.Reason, r.stderr)
	}
	r.exit = c.ExitCode
	return r
}
