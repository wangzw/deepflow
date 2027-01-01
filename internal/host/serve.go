package host

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"strings"
	"syscall"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/hostrun"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/log"
)

// msgListenersOpen is host's record of the listeners' bound addresses.
const msgListenersOpen = "the listeners are open"

// runService runs the service for a validated configuration with speed's
// Docker sandbox backend and the production wiring list, until a stop signal.
// It writes nothing to stdout; to stderr it writes the phase records the
// service log could not take, and only when one of them records a failure. A
// failure is returned.
func runService(ctx context.Context, cfg Config, _, stderr io.Writer) error {
	backend, err := dockerBackend()
	if err != nil {
		return err
	}
	return serve(ctx, cfg, backend, wiring, stderr)
}

// serve runs the service of cfg with backend as the sandbox backend and the
// modules of entries until SIGTERM or SIGINT arrives or ctx ends; a second
// signal gets the operating system's default handling. It returns nil after a
// normal stop, also when the only failure is listeners whose requests outlived
// the drain timeout, and after a stop signal that arrived before the listeners
// opened. The phase records the service log could not take go to stderr when
// one of them records a failure.
func serve(ctx context.Context, cfg Config, backend core.Module, entries []wiringEntry, stderr io.Writer) error {
	ctx, stop := hostrun.SignalContext(ctx, syscall.SIGTERM, os.Interrupt)
	defer stop()
	if err := checkListenAddress(cfg.Network); err != nil {
		return err
	}

	var diag bytes.Buffer
	a, err := newAssembly(ctx, cfg, backend, entries, &diag)
	if err != nil {
		if text := strings.TrimSpace(diag.String()); text != "" {
			return fmt.Errorf("%w\n%s", err, text)
		}
		return err
	}
	a.boot.signalled = ctx.Done()
	a.stderr = stderr
	served := false
	err = a.drive(ctx, core.StageServe, func(ctx context.Context, reg *core.Registry) error {
		served = true
		return a.whileServing(ctx, reg)
	})
	switch {
	case err == nil, onlyDrainTimeouts(err):
		return nil
	case !served && ctx.Err() != nil && errors.Is(err, context.Canceled):
		return nil
	}
	return a.setup.Explain(err)
}

// whileServing runs once both listeners are bound: it logs the bound
// addresses, signals the wired modules that the listeners are open, waits for
// the stop and sets the stop marker.
func (a *assembly) whileServing(ctx context.Context, reg *core.Registry) error {
	logger, err := log.NamedFor(reg, ModuleName)
	if err != nil {
		return fmt.Errorf("host: resolving the logger: %w", err)
	}
	router, err := core.Resolve[speedhttp.Router](reg)
	if err != nil {
		return fmt.Errorf("host: resolving the HTTP router: %w", err)
	}
	bound, ok := router.(speedhttp.ListenerAddresses)
	if !ok {
		return errors.New("host: speed's HTTP router does not report the listeners' addresses")
	}
	sessions, err := bound.ListenAddr(listenerSessions)
	if err != nil {
		return fmt.Errorf("host: reading the address of the %s listener: %w", listenerSessions, err)
	}
	browser, err := bound.ListenAddr(listenerBrowser)
	if err != nil {
		return fmt.Errorf("host: reading the address of the %s listener: %w", listenerBrowser, err)
	}

	logger.LogAttrs(ctx, slog.LevelInfo, msgListenersOpen,
		slog.String(listenerSessions, sessions), slog.String(listenerBrowser, browser))
	close(a.listenersOpen)

	<-ctx.Done()
	a.markStopping()
	return nil
}

// checkListenAddress returns an error unless the IP address of the sessions'
// listener belongs to a network interface of this host.
func checkListenAddress(n NetworkConfig) error {
	want := n.ListenAddress.Addr().WithZone("").Unmap()
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return fmt.Errorf("host: listing the addresses of this host's network interfaces to check %s: %w", keyListenAddress, err)
	}
	for _, a := range addrs {
		var ip net.IP
		switch v := a.(type) {
		case *net.IPNet:
			ip = v.IP
		case *net.IPAddr:
			ip = v.IP
		}
		if got, ok := netip.AddrFromSlice(ip); ok && got.Unmap() == want {
			return nil
		}
	}
	return fmt.Errorf("host: %s %s: no network interface of this host has the address %s; "+
		"the sandbox network %s must exist with %s as its gateway before the service starts",
		keyListenAddress, n.ListenAddress, want, n.SandboxNetwork, want)
}

// onlyDrainTimeouts reports whether every failure err joins is a listener
// whose requests outlived its drain timeout.
func onlyDrainTimeouts(err error) bool {
	if !errors.Is(err, speedhttp.ErrDrainTimeout) {
		return false
	}
	// The first error on err's chain that joins several is where the chain
	// branches; above it every error wraps one.
	var joined interface{ Unwrap() []error }
	if !errors.As(err, &joined) {
		return true
	}
	for _, cause := range joined.Unwrap() {
		if !onlyDrainTimeouts(cause) {
			return false
		}
	}
	return true
}
