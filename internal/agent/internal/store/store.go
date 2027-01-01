package store

import (
	"slices"

	"github.com/vislake/speed/pkg/clock"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/changeseq"
)

// Store is agent's tables over one database handle.
type Store struct {
	handle *gorm.DB
	seq    changeseq.Seq
	exec   port.Exec
	clock  clock.Clock
}

// New returns a store on handle, speed's database handle. seq is agent's
// change sequence. exec supplies only CommandActivity. clk stamps the times
// the store registers itself; every other time comes from the caller.
func New(handle *gorm.DB, seq changeseq.Seq, exec port.Exec, clk clock.Clock) *Store {
	return &Store{handle: handle, seq: seq, exec: exec, clock: clk}
}

var tables = []string{
	"agent_input_messages", "agent_questions", "agent_run_changes",
	"agent_run_model_usage", "agent_runs", "agent_sessions",
}

// Tables returns the names of agent's six tables, sorted.
func Tables() []string { return slices.Clone(tables) }
