package command

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

// queueKey is a main clone within one tenant.
type queueKey struct {
	tenant tenant.ID
	clone  string
}

// queues holds, per main clone, the unfinished commands in the order they run; the first is the head,
// the one requested or running.
type queues struct {
	mu sync.Mutex
	m  map[queueKey]*queue
}

type queue struct {
	mu      sync.Mutex
	members []member
}

type member struct {
	id      ids.CommandID
	created time.Time
}

func (q *queue) index(id ids.CommandID) int {
	return slices.IndexFunc(q.members, func(m member) bool { return m.id == id })
}

func (qs *queues) of(k queueKey) *queue {
	qs.mu.Lock()
	defer qs.mu.Unlock()
	if qs.m == nil {
		qs.m = map[queueKey]*queue{}
	}
	q := qs.m[k]
	if q == nil {
		q = &queue{}
		qs.m[k] = q
	}
	return q
}

// register runs insert while no other change of k's queue runs. insert is told whether the queue
// holds a command; when it reports an id, the id joins the tail as created at created.
func (qs *queues) register(k queueKey, created time.Time, insert func(busy bool) (ids.CommandID, bool)) {
	q := qs.of(k)
	q.mu.Lock()
	defer q.mu.Unlock()
	if id, ok := insert(len(q.members) > 0); ok {
		q.members = append(q.members, member{id: id, created: created})
	}
}

// place puts a command that is past its queue, a resend or a command taken over, into k's queue and
// reports whether it is the head. A command already in the queue keeps its place. Otherwise it
// becomes the head of an empty queue; in a queue with a head, which may be running, it goes behind
// the head and behind the other commands created before it, ahead of the rest.
func (qs *queues) place(k queueKey, id ids.CommandID, created time.Time) bool {
	q := qs.of(k)
	q.mu.Lock()
	defer q.mu.Unlock()
	if i := q.index(id); i >= 0 {
		return i == 0
	}
	i := 0
	if len(q.members) > 0 {
		rest := q.members[1:]
		i = 1 + len(rest)
		if j := slices.IndexFunc(rest, func(m member) bool { return m.created.After(created) }); j >= 0 {
			i = 1 + j
		}
	}
	q.members = slices.Insert(q.members, i, member{id: id, created: created})
	return i == 0
}

// advance takes ended out of k's queue. When ended was the head, the next command is offered its
// turn with takes; when takes returns false, that command is taken out too and the one after it is
// offered. takes runs without the queue's lock.
func (qs *queues) advance(k queueKey, ended ids.CommandID, takes func(ids.CommandID) bool) {
	q := qs.of(k)
	for {
		q.mu.Lock()
		i := q.index(ended)
		if i < 0 {
			q.mu.Unlock()
			return
		}
		q.members = slices.Delete(q.members, i, i+1)
		if i > 0 || len(q.members) == 0 {
			q.mu.Unlock()
			return
		}
		next := q.members[0].id
		q.mu.Unlock()
		if takes(next) {
			return
		}
		ended = next
	}
}

// nextTurn moves r's main clone queue past r in the background.
func (s *Service) nextTurn(ctx context.Context, r Record) {
	if r.MainClone == "" {
		return
	}
	tid, _ := tenant.FromContext(ctx)
	k := queueKey{tenant: tid, clone: r.MainClone}
	s.spawn(ctx, func(bg context.Context) {
		s.queues.advance(k, r.ID, func(id ids.CommandID) bool { return s.turn(bg, id) })
	})
}

// turn requests a command at its turn: a queued one, or a resend waiting behind the earlier head. It
// reports false for a finished command, which the queue skips; a command that is starting with a
// request made, or running, keeps its place.
func (s *Service) turn(ctx context.Context, id ids.CommandID) bool {
	r, err := s.readTurn(ctx, id)
	if err != nil {
		return !errors.Is(err, exec.ErrNoSuchCommand)
	}
	tid, _ := tenant.FromContext(ctx)
	unlock, err := s.keys.lock(ctx, lockKey{tenant: tid, key: r.Key})
	if err != nil {
		return true
	}
	defer unlock()
	if r, err = s.readTurn(ctx, id); err != nil {
		return !errors.Is(err, exec.ErrNoSuchCommand)
	}
	var m mode
	switch {
	case r.State == exec.CommandFinished:
		return false
	case r.State == exec.CommandQueued:
		m = modeTurn
	case r.State == exec.CommandStarting && r.BackendCommandID == "":
		m = modeResendTurn
	default:
		return true
	}
	_, err = s.request(ctx, r, m)
	return !errors.Is(err, errSkipped)
}

func (s *Service) readTurn(ctx context.Context, id ids.CommandID) (Record, error) {
	var r Record
	err := s.retry(ctx, "reading a command at its turn", id, func(c context.Context) error {
		var err error
		r, err = s.records.Command(c, id)
		return err
	})
	return r, err
}
