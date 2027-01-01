package cred

import (
	"context"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

// Records is the part of exec's sandbox and fetch records that delivery
// reads and writes. Each method runs in its own transaction and takes the
// tenant from ctx.
type Records interface {
	// Plan returns the plan recorded for the sandbox (store.GetSandbox, its
	// Plan field). A nil or empty result means no plan is recorded. It
	// returns exec.ErrNoSuchSandbox for an unknown sandbox.
	Plan(ctx context.Context, sandbox ids.SandboxID) ([]byte, error)

	// SetPlan stores the last applied plan record of the sandbox
	// (store.SetPlan). It returns exec.ErrNoSuchSandbox for an unknown
	// sandbox, and an error matching no exec sentinel for a destroyed one.
	SetPlan(ctx context.Context, sandbox ids.SandboxID, plan []byte) error

	// InsertFetch appends f to the command's fetch records (store.InsertFetch),
	// which fills the sequence number and the project. It returns
	// exec.ErrNoSuchCommand for an unknown command.
	InsertFetch(ctx context.Context, f Fetch) error
}

// Fetch is one telemetry record of taking named credentials for one launch.
// Missing is empty when OK. It never holds a value.
type Fetch struct {
	Command ids.CommandID
	Origin  exec.OriginID
	At      time.Time
	Names   []string
	OK      bool
	Missing []exec.MissingCredential
}
