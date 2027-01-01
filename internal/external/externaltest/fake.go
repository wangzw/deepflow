// Package externaltest provides an in-memory test double of the contract of
// package external.
package externaltest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
)

// Method names one method of the interfaces of package external, for error
// injection and call recording. The wait-for-change methods are not named.
type Method string

// The methods of the interfaces.
const (
	MethodRegister             Method = "Register"
	MethodConfirm              Method = "Confirm"
	MethodWithdraw             Method = "Withdraw"
	MethodSetObservation       Method = "SetObservation"
	MethodProject              Method = "Project"
	MethodProjectByName        Method = "ProjectByName"
	MethodListProjects         Method = "ListProjects"
	MethodChanges              Method = "Changes"
	MethodState                Method = "State"
	MethodOpenIssue            Method = "OpenIssue"
	MethodCloseIssue           Method = "CloseIssue"
	MethodReopenIssue          Method = "ReopenIssue"
	MethodLinkSubIssue         Method = "LinkSubIssue"
	MethodUnlinkSubIssue       Method = "UnlinkSubIssue"
	MethodStartCheck           Method = "StartCheck"
	MethodRetryCheck           Method = "RetryCheck"
	MethodRetryBranchCheck     Method = "RetryBranchCheck"
	MethodCancelCheck          Method = "CancelCheck"
	MethodCloseCheckRequest    Method = "CloseCheckRequest"
	MethodSegmentConclusion    Method = "SegmentConclusion"
	MethodBranchConclusion     Method = "BranchConclusion"
	MethodCapacity             Method = "Capacity"
	MethodHead                 Method = "Head"
	MethodContains             Method = "Contains"
	MethodFastForward          Method = "FastForward"
	MethodDeleteBranch         Method = "DeleteBranch"
	MethodRemoteURL            Method = "RemoteURL"
	MethodForgeGuide           Method = "ForgeGuide"
	MethodBranchURL            Method = "BranchURL"
	MethodForges               Method = "Forges"
	MethodForgeTokenCredential Method = "ForgeTokenCredential"
)

// Call is one recorded call.
type Call struct {
	// Method is the method called.
	Method Method
	// Project is the project argument, empty when the method has none.
	Project ids.ProjectID
	// Key is the idempotency key, empty when the method has none.
	Key ids.IdempotencyKey
	// Tx is the transaction argument of a query, as passed.
	Tx *gorm.DB
	// Args are the remaining arguments in order.
	Args []any
}

var errNoTenant = errors.New("externaltest: context carries no tenant")

type written struct {
	content string
	result  any
}

// Fake implements every interface of package external in memory. It is safe
// for concurrent use.
type Fake struct {
	mu sync.Mutex

	calls  []Call
	next   map[Method]error
	always map[Method]error

	dashboard seq
	appended  seq

	projects map[ids.ProjectID]*projectRec
	byDir    map[string]registration
	pending  map[ids.ProjectID]registration
	interval map[ids.ProjectID]time.Duration

	states     map[ids.ProjectID]external.State
	changes    []external.Change
	lastNumber int64

	keys    map[ids.IdempotencyKey]written
	counter int
	issues  map[string]*issueRec
	byItem  map[ids.ProjectID]map[ids.ItemID]string
	links   map[[3]string]bool
	checks  map[[2]string]*checkRec
	reqs    map[string]*checkRec

	heads        map[[2]string]external.BranchHead
	contains     map[[3]string]bool
	segments     map[[3]string]external.SegmentConclusion
	branchConcl  map[[2]string]external.BranchConclusion
	branchReruns map[[3]string]int
	capacity     map[ids.ProjectID]external.Capacity
	forges       []external.Forge
	credentials  map[string]credential
	guides       map[ids.ProjectID]string
}

type credential struct {
	id  string
	err error
}

// New returns an empty Fake.
func New() *Fake {
	return &Fake{
		next:         map[Method]error{},
		always:       map[Method]error{},
		projects:     map[ids.ProjectID]*projectRec{},
		byDir:        map[string]registration{},
		pending:      map[ids.ProjectID]registration{},
		interval:     map[ids.ProjectID]time.Duration{},
		states:       map[ids.ProjectID]external.State{},
		keys:         map[ids.IdempotencyKey]written{},
		issues:       map[string]*issueRec{},
		byItem:       map[ids.ProjectID]map[ids.ItemID]string{},
		links:        map[[3]string]bool{},
		checks:       map[[2]string]*checkRec{},
		reqs:         map[string]*checkRec{},
		heads:        map[[2]string]external.BranchHead{},
		contains:     map[[3]string]bool{},
		segments:     map[[3]string]external.SegmentConclusion{},
		branchConcl:  map[[2]string]external.BranchConclusion{},
		branchReruns: map[[3]string]int{},
		capacity:     map[ids.ProjectID]external.Capacity{},
		credentials:  map[string]credential{},
		guides:       map[ids.ProjectID]string{},
	}
}

// FailNext makes the next call of m return err. A nil err clears a pending
// failure.
func (f *Fake) FailNext(m Method, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		delete(f.next, m)
		return
	}
	f.next[m] = err
}

// FailAlways makes every call of m return err until it is cleared with a nil
// err.
func (f *Fake) FailAlways(m Method, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		delete(f.always, m)
		return
	}
	f.always[m] = err
}

// Calls returns every call so far in order, failed ones included.
func (f *Fake) Calls() []Call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Call(nil), f.calls...)
}

// enter records the call, then returns the tenant error or an injected error.
// The caller holds f.mu.
func (f *Fake) enter(ctx context.Context, c Call) error {
	f.calls = append(f.calls, c)
	if _, ok := tenant.FromContext(ctx); !ok {
		return errNoTenant
	}
	if err, ok := f.next[c.Method]; ok {
		delete(f.next, c.Method)
		return err
	}
	if err, ok := f.always[c.Method]; ok {
		return err
	}
	return nil
}

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", external.ErrInvalid, fmt.Sprintf(format, args...))
}

func checkKey(key ids.IdempotencyKey) error {
	if _, err := ids.ParseKey(string(key)); err != nil {
		return fmt.Errorf("%w: %w", external.ErrInvalid, err)
	}
	return nil
}

// replay looks the key up: a known key with the same content returns the
// first result, with different content ErrMismatch. The caller holds f.mu.
func (f *Fake) replay(key ids.IdempotencyKey, content string) (result any, replayed bool, err error) {
	w, ok := f.keys[key]
	if !ok {
		return nil, false, nil
	}
	if w.content != content {
		return nil, false, fmt.Errorf("%w: key %q was used for other content", external.ErrMismatch, key)
	}
	return w.result, true, nil
}

func (f *Fake) remember(key ids.IdempotencyKey, content string, result any) {
	f.keys[key] = written{content: content, result: result}
}

func content(m Method, project ids.ProjectID, args ...any) string {
	return fmt.Sprintf("%s|%s|%#v", m, project, args)
}

// newRef returns the next distinct number for generated refs.
func (f *Fake) newNumber() int {
	f.counter++
	return f.counter
}

// seq is a sequence with waiters, the private form of changeseq.Waiter.
type seq struct {
	mu sync.Mutex
	n  uint64
	ch chan struct{}
}

func (s *seq) ChangeSeq() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.n
}

func (s *seq) bump() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.n++
	if s.ch != nil {
		close(s.ch)
		s.ch = nil
	}
}

func (s *seq) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	for {
		s.mu.Lock()
		if s.n > seen {
			n := s.n
			s.mu.Unlock()
			return n, nil
		}
		if s.ch == nil {
			s.ch = make(chan struct{})
		}
		ch := s.ch
		s.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}
