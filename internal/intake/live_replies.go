package intake

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
)

const defaultLiveRetryAfter = time.Second

var _ liveReplies = (*liveService)(nil)

// liveConfig is what newLiveReplies needs. DB, Agent, Seq and Clock are
// required.
type liveConfig struct {
	// DB is the handle the current run of a conversation is read on; it must
	// not be a transaction.
	DB *gorm.DB
	// Agent gives the live output of runs.
	Agent LiveOutputs
	// Seq is bumped once for every batch that made a text longer.
	Seq bumper
	// Clock times the wait before a retry.
	Clock clock.Clock
	// Log receives what following cannot report to a caller; nil discards it.
	Log *slog.Logger
	// RetryAfter is the wait before asking again after a transient error;
	// zero or negative means one second.
	RetryAfter time.Duration
}

type liveKey struct {
	tenant tenant.ID
	conv   ids.ConversationID
}

// liveRun is the text kept for a conversation's run. text is guarded by the
// service's mutex; done is closed when the run's follower has returned.
type liveRun struct {
	run    ids.RunID
	text   *liveText
	cancel context.CancelFunc
	done   chan struct{}
}

// liveService follows the live output of assistant runs and serves the text
// of each conversation's current run. Safe for concurrent use.
type liveService struct {
	cfg liveConfig
	log *slog.Logger
	wg  sync.WaitGroup

	mu      sync.Mutex
	stopped bool
	runs    map[liveKey]*liveRun
}

// newLiveReplies returns the live-reply service over c, or an error naming
// every missing dependency.
func newLiveReplies(c liveConfig) (*liveService, error) {
	var errs []error
	for _, f := range []struct {
		name    string
		missing bool
	}{
		{"DB", c.DB == nil},
		{"Agent", c.Agent == nil},
		{"Seq", c.Seq == nil},
		{"Clock", c.Clock == nil},
	} {
		if f.missing {
			errs = append(errs, fmt.Errorf("intake: live config: %s is required", f.name))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	if c.RetryAfter <= 0 {
		c.RetryAfter = defaultLiveRetryAfter
	}
	log := c.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &liveService{cfg: c, log: log, runs: map[liveKey]*liveRun{}}, nil
}

// watch starts following run as conv's current run unless conv already keeps
// run; a different run kept for conv is dropped and its follower stopped.
// Without a tenant in ctx, or after stop, it does nothing.
func (s *liveService) watch(ctx context.Context, conv ids.ConversationID, run ids.RunID) {
	id, ok := tenant.FromContext(ctx)
	if !ok {
		s.log.Warn("live reply: watch without a tenant is ignored",
			"conversation", string(conv), "run", string(run))
		return
	}
	key := liveKey{tenant: id, conv: conv}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return
	}
	if old := s.runs[key]; old != nil {
		if old.run == run {
			return
		}
		old.cancel()
	}
	fctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	r := &liveRun{run: run, text: &liveText{}, cancel: cancel, done: make(chan struct{})}
	s.runs[key] = r
	s.wg.Add(1)
	go s.follow(fctx, key, r)
}

// follow reads r's items from position 0 until the output has ended or is
// gone, ctx ends, or r is no longer kept.
func (s *liveService) follow(ctx context.Context, key liveKey, r *liveRun) {
	defer s.wg.Done()
	defer close(r.done)
	var from int64
	for {
		batch, err := s.cfg.Agent.LiveOutput(ctx, r.run, from, true)
		switch {
		case err == nil:
		case ctx.Err() != nil:
			return
		case errors.Is(err, ErrLiveOutputGone):
			s.log.Info("live reply: the run has no live output",
				"tenant", string(key.tenant), "conversation", string(key.conv), "run", string(r.run))
			return
		default:
			s.log.Warn("live reply: could not read the run's output; retrying",
				"tenant", string(key.tenant), "conversation", string(key.conv), "run", string(r.run),
				"class", errClass(err))
			if !s.pause(ctx) {
				return
			}
			continue
		}
		grew, kept := s.addItems(key, r, batch.Items)
		if !kept {
			return
		}
		if grew {
			s.cfg.Seq.Bump()
		}
		if batch.Ended {
			return
		}
		from = batch.Next
	}
}

// addItems appends items to r's text while r is kept for key. It reports
// whether the text grew and whether r is kept.
func (s *liveService) addItems(key liveKey, r *liveRun, items []LiveItem) (grew, kept bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.runs[key] != r {
		return false, false
	}
	for _, item := range items {
		if r.text.add(item) {
			grew = true
		}
	}
	return grew, true
}

// pause waits RetryAfter and reports false when ctx ended first.
func (s *liveService) pause(ctx context.Context) bool {
	t := s.cfg.Clock.NewTimer(s.cfg.RetryAfter)
	defer t.Stop()
	select {
	case <-t.C():
		return true
	case <-ctx.Done():
		return false
	}
}

// stop ends every following and waits for the followers to return, or
// returns ctx's error when ctx ends first. Later watch calls do nothing; read
// keeps working.
func (s *liveService) stop(ctx context.Context) error {
	s.mu.Lock()
	s.stopped = true
	for _, r := range s.runs {
		r.cancel()
	}
	s.mu.Unlock()
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("intake: stop following live replies: %w", ctx.Err())
	}
}

// read returns conv's live reply from position from. It returns an error
// wrapping ErrInvalidRequest when from.From is negative and one wrapping
// tenant.ErrNoTenantInContext when ctx has no tenant.
func (s *liveService) read(ctx context.Context, conv ids.ConversationID, from LivePosition) (LiveReply, error) {
	if from.From < 0 {
		return LiveReply{}, fmt.Errorf("%w: from: negative", ErrInvalidRequest)
	}
	id, ok := tenant.FromContext(ctx)
	if !ok {
		return LiveReply{}, fmt.Errorf("intake: read live reply: %w", tenant.ErrNoTenantInContext)
	}
	key := liveKey{tenant: id, conv: conv}
	s.mu.Lock()
	var kept ids.RunID
	if r := s.runs[key]; r != nil {
		kept = r.run
	}
	s.mu.Unlock()

	open, keptEnded, err := s.currentRun(ctx, conv, kept)
	if err != nil {
		return LiveReply{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.runs[key]
	if r != nil && keptEnded && r.run == kept {
		r.cancel()
		delete(s.runs, key)
		r = nil
	}
	if open == "" {
		return LiveReply{}, nil
	}
	reply := LiveReply{Run: open}
	if r == nil || r.run != open {
		return reply, nil
	}
	if from.Run == open {
		if rest, ok := r.text.rest(from.From); ok {
			reply.From, reply.Text = from.From, rest
			return reply, nil
		}
	}
	reply.Text, _ = r.text.rest(0)
	return reply, nil
}

// currentRun returns conv's open run, empty when it has none, and whether run
// kept has an outcome, read in a read-only transaction of its own.
func (s *liveService) currentRun(ctx context.Context, conv ids.ConversationID, kept ids.RunID) (open ids.RunID, keptEnded bool, err error) {
	var rows []runRow
	err = dbtx.ReadOnly(ctx, s.cfg.DB, nil, func(tx *gorm.DB) error {
		return tx.Select("run_id", "outcome").
			Where("conversation_id = ? AND run_id <> '' AND (outcome = '' OR run_id = ?)", string(conv), string(kept)).
			Order("planned_at DESC").Find(&rows).Error
	})
	if err != nil {
		return "", false, fmt.Errorf("intake: read current run: %w", err)
	}
	for _, row := range rows {
		switch {
		case row.Outcome == "" && open == "":
			open = ids.RunID(row.RunID)
		case row.Outcome != "" && row.RunID == string(kept):
			keptEnded = true
		}
	}
	return open, keptEnded, nil
}
