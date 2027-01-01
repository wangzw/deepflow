package receive

import (
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/tenant"
	rpcstatus "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/queue"
)

const (
	contentTypeProtobuf = "application/x-protobuf"

	// rpcInvalidArgument is google.rpc.Code INVALID_ARGUMENT.
	rpcInvalidArgument = 3
)

// Config holds what a Receiver needs; every field is required.
type Config struct {
	// Queue takes the batches and the drops.
	Queue *queue.Queue
	// Callers identifies the run of a request.
	Callers telemetry.Callers
	// Clock dates the drops.
	Clock clock.Clock
	// CommandTextLimit is the most bytes kept of a command's text.
	CommandTextLimit int
	// RequestSizeLimit is the largest accepted request body in bytes, after
	// decompression.
	RequestSizeLimit int64
}

// Receiver is the receive address of telemetry.
type Receiver struct {
	cfg Config
}

var _ telemetry.Receiver = (*Receiver)(nil)

// New returns a Receiver, or an error naming every missing or non-positive
// field of c.
func New(c Config) (*Receiver, error) {
	var errs []error
	if c.Queue == nil {
		errs = append(errs, errors.New("receive: Queue is required"))
	}
	if c.Callers == nil {
		errs = append(errs, errors.New("receive: Callers is required"))
	}
	if c.Clock == nil {
		errs = append(errs, errors.New("receive: Clock is required"))
	}
	if c.CommandTextLimit <= 0 {
		errs = append(errs, errors.New("receive: CommandTextLimit must be positive"))
	}
	if c.RequestSizeLimit <= 0 {
		errs = append(errs, errors.New("receive: RequestSizeLimit must be positive"))
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return &Receiver{cfg: c}, nil
}

// Handler returns the OTLP/HTTP logs handler. It takes the run only from
// Callers, answers a refused request with 415, 413 or 400 and a
// google.rpc.Status, offers the kept events to the queue before answering 200,
// and never touches the database.
func (r *Receiver) Handler() http.Handler { return http.HandlerFunc(r.serve) }

func (r *Receiver) serve(w http.ResponseWriter, req *http.Request) {
	caller, hasCaller := r.callerOf(req)

	body, rejection := r.readBody(w, req)
	if rejection != nil {
		r.refuse(w, caller, hasCaller, *rejection)
		return
	}
	got, err := decodeRequest(body, r.cfg.CommandTextLimit)
	if err != nil {
		r.refuse(w, caller, hasCaller, undecodable(http.StatusBadRequest, "request body is not OTLP logs"))
		return
	}

	switch {
	case !hasCaller:
		r.drop(queue.Drop{Reason: telemetry.DropUnknownRun, Count: int64(len(got.events))})
	default:
		if got.noSequence > 0 {
			r.drop(queue.Drop{Tenant: caller.Tenant, Run: caller.Run, Reason: telemetry.DropNoSequence, Count: got.noSequence})
		}
		if len(got.events) > 0 {
			r.cfg.Queue.Offer(queue.Batch{Tenant: caller.Tenant, Run: caller.Run, Events: got.events})
		}
	}

	w.Header().Set("Content-Type", contentTypeProtobuf)
	w.WriteHeader(http.StatusOK)
}

// callerOf returns the caller of req. There is a caller only when the port
// names one and the tenant that agent's layer entered into the context is the
// caller's tenant.
func (r *Receiver) callerOf(req *http.Request) (telemetry.Caller, bool) {
	ctx := req.Context()
	c, err := r.cfg.Callers.CallerOf(ctx)
	if err != nil || c.Tenant == "" {
		return telemetry.Caller{}, false
	}
	if t, ok := tenant.FromContext(ctx); !ok || t != c.Tenant {
		return telemetry.Caller{}, false
	}
	return c, true
}

// rejection is a request refused before it was decoded into events.
type rejection struct {
	status  int
	reason  telemetry.DropReason
	message string
}

func undecodable(status int, message string) rejection {
	return rejection{status: status, reason: telemetry.DropUndecodable, message: message}
}

func oversize() rejection {
	return rejection{status: http.StatusRequestEntityTooLarge, reason: telemetry.DropOversize, message: "request body is over the size limit"}
}

// readBody checks the headers and returns the decompressed body, or says why
// the request is refused.
func (r *Receiver) readBody(w http.ResponseWriter, req *http.Request) ([]byte, *rejection) {
	fail := func(rj rejection) ([]byte, *rejection) { return nil, &rj }
	limit := r.cfg.RequestSizeLimit

	if mt, _, err := mime.ParseMediaType(req.Header.Get("Content-Type")); err != nil || mt != contentTypeProtobuf {
		return fail(undecodable(http.StatusUnsupportedMediaType, "content type must be "+contentTypeProtobuf))
	}
	gzipped := false
	switch enc := strings.ToLower(strings.TrimSpace(req.Header.Get("Content-Encoding"))); enc {
	case "", "identity":
	case "gzip":
		gzipped = true
	default:
		return fail(undecodable(http.StatusUnsupportedMediaType, "content encoding is not supported"))
	}
	if req.ContentLength > limit {
		return fail(oversize())
	}

	var in io.Reader = http.MaxBytesReader(w, req.Body, limit)
	if gzipped {
		zr, err := gzip.NewReader(in)
		if err != nil {
			return fail(readFailure(err))
		}
		defer func() { _ = zr.Close() }()
		in = zr
	}
	body, err := io.ReadAll(io.LimitReader(in, limit+1))
	if err != nil {
		return fail(readFailure(err))
	}
	if int64(len(body)) > limit {
		return fail(oversize())
	}
	return body, nil
}

func readFailure(err error) rejection {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return oversize()
	}
	return undecodable(http.StatusBadRequest, "request body cannot be read")
}

// refuse counts the refused request as one drop and answers with a
// google.rpc.Status that names the reason and holds no request content.
func (r *Receiver) refuse(w http.ResponseWriter, c telemetry.Caller, hasCaller bool, rj rejection) {
	d := queue.Drop{Reason: rj.reason, Count: 1}
	if hasCaller {
		d.Tenant, d.Run = c.Tenant, c.Run
	}
	r.drop(d)

	msg, err := proto.Marshal(&rpcstatus.Status{Code: rpcInvalidArgument, Message: fmt.Sprintf("%s: %s", rj.reason, rj.message)})
	if err != nil {
		msg = nil
	}
	w.Header().Set("Content-Type", contentTypeProtobuf)
	w.WriteHeader(rj.status)
	_, _ = w.Write(msg)
}

func (r *Receiver) drop(d queue.Drop) {
	if d.Count <= 0 {
		return
	}
	d.Day = r.cfg.Clock.Now()
	r.cfg.Queue.RecordDrop(d)
}
