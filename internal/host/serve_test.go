package host

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/vislake/speed/pkg/core"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/tenant"
)

const (
	serveWait         = 60 * time.Second
	serveTenantHeader = "X-Servetest-Tenant"
	servePagePath     = "/"
	serveAPIPath      = "/api/v1/servetest/echo"
	serveHoldPath     = "/servetest/hold"
)

// issue adds a token of run to v's table and returns it.
func (v *asmVerifier) issue(run string) string {
	token := "dfr_" + rand.Text()
	v.mu.Lock()
	v.runs[sha256.Sum256([]byte(token))] = run
	v.mu.Unlock()
	return token
}

// serveEntries returns the production wiring list without agent's entry, the
// test verifier v, the test tool, extra and the stand-ins asmStubs adds for
// them.
func serveEntries(v *asmVerifier, extra ...wiringEntry) []wiringEntry {
	return asmStubs(append(append(asmProduction(), asmVerifierWiring(v), asmToolWiring()), extra...))
}

// serveOpened is what serveWatch saw when the listeners-open signal arrived.
type serveOpened struct {
	sessions, browser string
	err               error
}

// serveWatch is a wired module that reads both listeners' bound addresses as
// soon as the listeners-open signal arrives, and reports when its context
// ends after that.
type serveWatch struct {
	open     <-chan struct{}
	opened   chan serveOpened
	stopping chan struct{}
}

func newServeWatch() *serveWatch {
	return &serveWatch{opened: make(chan serveOpened, 1), stopping: make(chan struct{})}
}

func (w *serveWatch) entry() wiringEntry {
	return wiringEntry{module: "servetest-watch", build: func(in wireInput) ([]core.Module, error) {
		w.open = in.listenersOpen
		return []core.Module{{
			Name:     "servetest.watch",
			Requires: []core.Requirement{{Token: (*speedhttp.Router)(nil)}},
			Start: func(ctx context.Context, reg *core.Registry, _ any) error {
				router, err := core.Resolve[speedhttp.Router](reg)
				if err != nil {
					return err
				}
				bound, ok := router.(speedhttp.ListenerAddresses)
				if !ok {
					return errors.New("servetest: the router reports no addresses")
				}
				go func() {
					select {
					case <-w.open:
					case <-ctx.Done():
						return
					}
					sessions, sessionsErr := bound.ListenAddr(listenerSessions)
					browser, browserErr := bound.ListenAddr(listenerBrowser)
					w.opened <- serveOpened{sessions: sessions, browser: browser, err: errors.Join(sessionsErr, browserErr)}
					<-ctx.Done()
					close(w.stopping)
				}()
				return nil
			},
		}}, nil
	}}
}

// signalled reports whether the listeners-open signal was given.
func (w *serveWatch) signalled() bool {
	select {
	case <-w.open:
		return true
	default:
		return false
	}
}

// serveBrowserEntry returns a wiring entry routing a page and an API call on
// the browser endpoint; both answer with the tenant the request carries, and
// with hold, GET /servetest/hold holds the request until it ends, calling
// held first.
func serveBrowserEntry(hold bool, held func()) wiringEntry {
	answer := func(c *gin.Context) string {
		id, _ := tenant.FromContext(c.Request.Context())
		c.Header(serveTenantHeader, string(id))
		return string(id)
	}
	return asmEntry("servetest-browser", core.Module{
		Name:     "servetest.browser",
		Requires: []core.Requirement{{Token: (*speedhttp.Router)(nil)}},
		Init: func(_ context.Context, reg *core.Registry, _ any) error {
			router, err := core.Resolve[speedhttp.Router](reg)
			if err != nil {
				return err
			}
			endpoint, err := router.Endpoint(endpointBrowser)
			if err != nil {
				return err
			}
			endpoint.Route(http.MethodGet, servePagePath, func(c *gin.Context) {
				answer(c)
				c.Data(http.StatusOK, "text/html; charset=utf-8", []byte("<!doctype html><title>deepflow</title>\n"))
			})
			endpoint.Route(http.MethodPost, serveAPIPath, func(c *gin.Context) {
				c.JSON(http.StatusOK, map[string]string{"tenant": answer(c)})
			})
			if hold {
				endpoint.Route(http.MethodGet, serveHoldPath, func(c *gin.Context) {
					held()
					select {
					case <-c.Request.Context().Done():
					case <-time.After(5 * time.Minute):
					}
					c.Status(http.StatusNoContent)
				})
			}
			return nil
		},
	})
}

// serveRun is a service run in this process.
type serveRun struct {
	watch  *serveWatch
	cancel context.CancelFunc
	done   chan error
	ended  bool
	err    error
}

// serveStart runs the service of cfg with the stub backend, the production
// wiring list without agent's entry, v, the test tool, a serveWatch and extra
// until stop is called or the test ends.
func serveStart(t *testing.T, cfg Config, v *asmVerifier, extra ...wiringEntry) *serveRun {
	t.Helper()
	watch := newServeWatch()
	return serveRunOf(t, cfg, watch, serveEntries(v, append([]wiringEntry{watch.entry()}, extra...)...))
}

// serveRunOf runs the service of cfg with the stub backend and entries, which
// include watch's entry, until stop is called or the test ends.
func serveRunOf(t *testing.T, cfg Config, watch *serveWatch, entries []wiringEntry) *serveRun {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r := &serveRun{watch: watch, cancel: cancel, done: make(chan error, 1)}
	backend := asmBackend(t)
	go func() { r.done <- serve(ctx, cfg, backend, entries, io.Discard) }()
	t.Cleanup(func() { r.stop(t) })
	return r
}

// waitOpen returns the listeners' addresses once they are open; the test
// fails when the run ends first.
func (r *serveRun) waitOpen(t *testing.T) serveOpened {
	t.Helper()
	select {
	case o := <-r.watch.opened:
		if o.err != nil {
			t.Fatalf("the listeners-open signal came before the addresses were bound: %v", o.err)
		}
		return o
	case err := <-r.done:
		r.ended, r.err = true, err
		t.Fatalf("the service ended before the listeners opened: %v", err)
	case <-time.After(serveWait):
		t.Fatal("the listeners did not open")
	}
	return serveOpened{}
}

// wait returns the run's result once it ends.
func (r *serveRun) wait(t *testing.T) error {
	t.Helper()
	if !r.ended {
		select {
		case r.err = <-r.done:
			r.ended = true
		case <-time.After(serveWait):
			t.Fatal("the service did not end")
		}
	}
	return r.err
}

// stop ends the run's context and returns its result.
func (r *serveRun) stop(t *testing.T) error {
	t.Helper()
	r.cancel()
	return r.wait(t)
}

type serveResponse struct {
	status int
	header http.Header
	body   string
}

// serveDo sends one request to address with host as the Host header when it
// is not empty.
func serveDo(t *testing.T, method, address, path, host string, header map[string]string, body string) serveResponse {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, "http://"+address+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if host != "" {
		req.Host = host
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := (&http.Client{Timeout: 20 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("%s %s: reading the answer: %v", method, path, err)
	}
	return serveResponse{status: resp.StatusCode, header: resp.Header, body: string(raw)}
}

// serveRPC posts one JSON-RPC message to the MCP server at address, with
// token in the run scheme when it is not empty.
func serveRPC(t *testing.T, address, token, message string) serveResponse {
	t.Helper()
	header := map[string]string{"Content-Type": "application/json", "Accept": "application/json, text/event-stream"}
	if token != "" {
		header["Authorization"] = asmRunScheme + " " + token
	}
	return serveDo(t, http.MethodPost, address, mcpServerPath, "", header, message)
}

// TestServeListeners checks the two listeners of a running service: the
// gate on the sessions' endpoints, the MCP server and its tool replay, and
// the tenant and host checks of the browser endpoint.
func TestServeListeners(t *testing.T) {
	cfg := asmConfig(t)
	v := newAsmVerifier()
	token := v.issue("11111111-1111-4111-8111-111111111111")
	run := serveStart(t, cfg, v, serveBrowserEntry(false, nil))
	open := run.waitOpen(t)

	t.Run("sessions without a token", func(t *testing.T) {
		for _, req := range []struct{ method, path string }{
			{http.MethodPost, mcpServerPath},
			{http.MethodGet, "/" + asmToolPrefix + asmToolPath},
			{http.MethodPost, prefixTelemetry + "/v1/logs"},
		} {
			r := serveDo(t, req.method, open.sessions, req.path, "", map[string]string{"Content-Type": "application/json"}, "{}")
			// An authentication scheme is matched without regard to case.
			scheme, _, _ := strings.Cut(r.header.Get("WWW-Authenticate"), " ")
			if r.status != http.StatusUnauthorized || !strings.EqualFold(scheme, asmRunScheme) {
				t.Errorf("%s %s: status %d, WWW-Authenticate %q, want 401 asking for %s", req.method, req.path,
					r.status, r.header.Get("WWW-Authenticate"), asmRunScheme)
			}
		}
	})

	t.Run("MCP with a token", func(t *testing.T) {
		r := serveRPC(t, open.sessions, token, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":`+
			`{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"servetest","version":"1"}}}`)
		var initialized struct {
			Result struct {
				ServerInfo struct{ Name string } `json:"serverInfo"`
			}
		}
		if r.status != http.StatusOK || json.Unmarshal([]byte(r.body), &initialized) != nil || initialized.Result.ServerInfo.Name != mcpServerName {
			t.Errorf("initialize: status %d, body %s; want 200 from the server %s", r.status, r.body, mcpServerName)
		}

		r = serveRPC(t, open.sessions, token, `{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`)
		var listed struct {
			Result struct{ Tools []struct{ Name string } }
		}
		if r.status != http.StatusOK || json.Unmarshal([]byte(r.body), &listed) != nil ||
			!slices.ContainsFunc(listed.Result.Tools, func(tool struct{ Name string }) bool { return tool.Name == asmToolName }) {
			t.Errorf("tools/list: status %d, body %s; want the tool %s", r.status, r.body, asmToolName)
		}

		r = serveRPC(t, open.sessions, token, `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"`+asmToolName+`","arguments":{}}}`)
		var called struct {
			Result struct {
				IsError bool `json:"isError"`
			}
		}
		if r.status != http.StatusOK || json.Unmarshal([]byte(r.body), &called) != nil || called.Result.IsError ||
			!strings.Contains(r.body, asmToolAnswer) {
			t.Errorf("tools/call: status %d, body %s; want the handler's answer %q", r.status, r.body, asmToolAnswer)
		}
	})

	t.Run("browser", func(t *testing.T) {
		page := serveDo(t, http.MethodGet, open.browser, servePagePath, "", nil, "")
		if page.status != http.StatusOK || page.header.Get(serveTenantHeader) != singleTenantID {
			t.Errorf("page: status %d, tenant %q; want 200 in tenant %s", page.status, page.header.Get(serveTenantHeader), singleTenantID)
		}
		api := serveDo(t, http.MethodPost, open.browser, serveAPIPath, "", map[string]string{"Content-Type": "application/json"}, "{}")
		if api.status != http.StatusOK || api.header.Get(serveTenantHeader) != singleTenantID {
			t.Errorf("POST %s: status %d, tenant %q, body %s; want 200 in tenant %s", serveAPIPath, api.status,
				api.header.Get(serveTenantHeader), api.body, singleTenantID)
		}
		for _, req := range []struct{ method, path string }{{http.MethodGet, servePagePath}, {http.MethodPost, serveAPIPath}} {
			r := serveDo(t, req.method, open.browser, req.path, "evil.example", map[string]string{"Content-Type": "application/json"}, "{}")
			if r.status != http.StatusForbidden || !strings.Contains(r.body, "urn:speed:http:host-not-allowed") {
				t.Errorf("%s %s for evil.example: status %d, body %s; want 403 host-not-allowed", req.method, req.path, r.status, r.body)
			}
		}
		if r := serveRPC(t, open.browser, "", `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`); r.status != http.StatusNotFound {
			t.Errorf("POST %s on the browser listener: status %d, want 404", mcpServerPath, r.status)
		}
	})

	if err := run.stop(t); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if got := asmKinds(t, cfg); !slices.Equal(got, []string{string(LifecycleStart), string(LifecycleStop)}) {
		t.Errorf("lifecycle rows %v, want start and stop", got)
	}
	asmHealthy(t, cfg)
}

// serveHoldPort returns an address on loopback that a listener of this test
// holds until the test ends.
func serveHoldPort(t *testing.T) netip.AddrPort {
	t.Helper()
	held, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = held.Close() })
	return netip.MustParseAddrPort(held.Addr().String())
}

// TestServeSignalsListenersOpen checks that the listeners-open signal comes
// only once both listeners are bound, and never when a listener cannot bind.
func TestServeSignalsListenersOpen(t *testing.T) {
	t.Run("both bound", func(t *testing.T) {
		cfg := asmConfig(t)
		run := serveStart(t, cfg, newAsmVerifier())
		open := run.waitOpen(t)
		for name, address := range map[string]string{listenerSessions: open.sessions, listenerBrowser: open.browser} {
			if a, err := netip.ParseAddrPort(address); err != nil || a.Port() == 0 {
				t.Errorf("listener %s: address %q at the signal, want a bound port", name, address)
			}
		}
		if err := run.stop(t); err != nil {
			t.Fatal(err)
		}
		asmHealthy(t, cfg)
	})

	t.Run("port in use", func(t *testing.T) {
		cfg := asmConfig(t)
		cfg.Network.ListenAddress = serveHoldPort(t)
		run := serveStart(t, cfg, newAsmVerifier())
		err := run.wait(t)
		if !errors.Is(err, speedhttp.ErrListen) || !strings.Contains(err.Error(), `"`+listenerSessions+`"`) {
			t.Fatalf("serve: %v, want speed's ErrListen naming the listener %s", err, listenerSessions)
		}
		if run.watch.signalled() {
			t.Error("the listeners-open signal was given although a listener did not bind")
		}
		if got := asmKinds(t, cfg); !slices.Equal(got, []string{string(LifecycleStart)}) {
			t.Errorf("lifecycle rows %v, want the start only", got)
		}
	})
}

// TestServeRefusesListenAddressNotOnHost checks that a sessions address no
// interface of the host has is refused before the data directory is touched.
func TestServeRefusesListenAddressNotOnHost(t *testing.T) {
	cfg := asmConfig(t)
	cfg.Network.ListenAddress = netip.MustParseAddrPort("192.0.2.1:7400")
	err := serve(t.Context(), cfg, asmBackend(t), serveEntries(newAsmVerifier()), io.Discard)
	if err == nil || !strings.Contains(err.Error(), "192.0.2.1:7400") || !strings.Contains(err.Error(), cfg.Network.SandboxNetwork) {
		t.Fatalf("serve: %v, want an error naming 192.0.2.1:7400 and the sandbox network %s", err, cfg.Network.SandboxNetwork)
	}
	for _, path := range []string{cfg.Paths.DataDir, ServiceLogFile(cfg.Paths.DataDir), filepath.Join(cfg.Paths.DataDir, databaseFileName)} {
		if _, statErr := os.Stat(path); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("%s exists after the refused start: %v", path, statErr)
		}
	}
}
