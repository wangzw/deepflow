package cred

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/credential/delivery"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
)

const (
	// carrierKind is the carrier kind of speed's sandbox carrier.
	carrierKind = "sandbox"

	defaultDeliverWait  = 3 * time.Minute
	defaultPollInterval = time.Second
	maxKnownHosts       = 1 << 20
)

// errKnownHostsTooLarge is the cause of reading a known_hosts file over
// maxKnownHosts bytes.
var errKnownHostsTooLarge = errors.New("the known_hosts file is too large")

// DeliveryConfig is what NewDelivery builds a Delivery from.
type DeliveryConfig struct {
	// Credentials is exec's credential service; its options name the
	// known_hosts file and the SSH agent.
	Credentials *Service
	Deliveries  delivery.Deliveries
	External    port.External
	Records     Records
	Clock       clock.Clock
	// Logger receives the platforms left out of a plan and the variables
	// without credentials a launch cannot be given; nil discards.
	Logger *slog.Logger
	// DeliverWait is the longest Deliver waits for files and helpers after
	// applying or syncing; zero means 3 minutes. Keep it above speed
	// delivery's lease-duration.
	DeliverWait time.Duration
	// PollInterval is how often Deliver reads the delivery status while it
	// waits; zero means 1 second.
	PollInterval time.Duration
}

// Delivery puts platform tokens, the signing helper and known_hosts into
// sandboxes through speed's credential delivery, and gives each launch its
// variables.
type Delivery struct {
	creds      *Service
	deliveries delivery.Deliveries
	external   port.External
	records    Records
	clock      clock.Clock
	logger     *slog.Logger
	wait, poll time.Duration
	turns      turns
}

// NewDelivery returns a Delivery, or an error naming each missing field and
// negative duration of c.
func NewDelivery(c DeliveryConfig) (*Delivery, error) {
	var problems []string
	for _, f := range []struct {
		name string
		nil  bool
	}{
		{"Credentials", c.Credentials == nil},
		{"Deliveries", c.Deliveries == nil},
		{"External", c.External == nil},
		{"Records", c.Records == nil},
		{"Clock", c.Clock == nil},
	} {
		if f.nil {
			problems = append(problems, f.name+" is nil")
		}
	}
	if c.DeliverWait < 0 {
		problems = append(problems, "DeliverWait is negative")
	}
	if c.PollInterval < 0 {
		problems = append(problems, "PollInterval is negative")
	}
	if len(problems) > 0 {
		return nil, fmt.Errorf("delivery configuration: %s", strings.Join(problems, "; "))
	}
	d := &Delivery{
		creds: c.Credentials, deliveries: c.Deliveries, external: c.External, records: c.Records, clock: c.Clock,
		logger: c.Logger, wait: c.DeliverWait, poll: c.PollInterval,
	}
	if d.logger == nil {
		d.logger = slog.New(slog.DiscardHandler)
	}
	if d.wait == 0 {
		d.wait = defaultDeliverWait
	}
	if d.poll == 0 {
		d.poll = defaultPollInterval
	}
	return d, nil
}

// Variables returns the names and prefixes of the variables delivery puts
// into commands.
func (d *Delivery) Variables() (names, prefixes []string) { return ownVariables() }

// turns lets one Deliver or LaunchEnv run at a time per tenant and sandbox.
type turns struct{ locks nameLocks }

// take waits for the turn of the sandbox, or for the end of ctx, and returns
// the function that ends the turn.
func (t *turns) take(ctx context.Context, tn tenant.ID, sandbox ids.SandboxID) (func(), error) {
	return t.locks.lock(ctx, nameKey{tenant: tn, name: string(sandbox)})
}

func environment(backendID string) delivery.Environment {
	return delivery.Environment{Kind: carrierKind, ID: backendID}
}

// speedClasses are the sentinels of speed's credential delivery and
// credential modules an error is classified by, in the order they are tried.
var speedClasses = []error{
	delivery.ErrInvalidPlan, delivery.ErrUnsupported, delivery.ErrNotFound, delivery.ErrNotRunning,
	delivery.ErrBusy, delivery.ErrGone,
	credential.ErrNotFound, credential.ErrInvalidUse, credential.ErrInvalidSpec, credential.ErrNameTaken,
	credential.ErrIDTaken, credential.ErrUnknownKind, credential.ErrNotPermitted, credential.ErrUnavailable,
	credential.ErrInUse, credential.ErrQuotaExceeded, credential.ErrAccountChange, credential.ErrUnsupported,
	credential.ErrPending, credential.ErrAuthFailed, credential.ErrUpstream, credential.ErrAddressNotAllowed,
	credential.ErrUnknownKey, credential.ErrRejected, credential.ErrBadParams,
}

// speedError returns nil for nil, and otherwise an error that says what
// failed and wraps the context error or the speed sentinel err matches. The
// rest of err's text, which may name the daemon's host paths, is dropped.
func speedError(what string, err error) error {
	if err == nil {
		return nil
	}
	for _, class := range append([]error{context.Canceled, context.DeadlineExceeded}, speedClasses...) {
		if errors.Is(err, class) {
			return fmt.Errorf("%s: %w", what, class)
		}
	}
	return fmt.Errorf("%s: the credential module failed with an unclassified error", what)
}

// knownHostsError returns an error that says the known_hosts file could not
// be read and wraps the cause of err without the configured host path that a
// *fs.PathError carries.
func knownHostsError(err error) error {
	var pe *fs.PathError
	if errors.As(err, &pe) {
		err = pe.Err
	}
	return fmt.Errorf("read the known_hosts file: %w", err)
}

// readKnownHosts returns the content of the known_hosts file in the options:
// empty when the options name none or the file does not exist.
func (d *Delivery) readKnownHosts() ([]byte, error) {
	path := d.creds.opts.KnownHosts
	if path == "" {
		return nil, nil
	}
	f, err := os.Open(filepath.Clean(path))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, knownHostsError(err)
	}
	defer func() { _ = f.Close() }()
	b, err := io.ReadAll(io.LimitReader(f, maxKnownHosts+1))
	if err != nil {
		return nil, knownHostsError(err)
	}
	if len(b) > maxKnownHosts {
		return nil, fmt.Errorf("the known_hosts file is larger than %d bytes: %w", maxKnownHosts, errKnownHostsTooLarge)
	}
	return b, nil
}
