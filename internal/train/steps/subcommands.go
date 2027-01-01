package steps

import (
	"io"

	"github.com/vislake/speed/pkg/config"

	"github.com/wangzw/deepflow/internal/stepkit"
)

// Subcommands returns the merge train's script steps for the step program: every step
// writes its one result document to stdout and git's and the check command's messages to
// stderr, and takes the process environment as its base environment. Constructing the list starts nothing.
func Subcommands(stdout, stderr io.Writer) []stepkit.Subcommand {
	r := &runner{stdout: stdout, stderr: stderr}
	return []stepkit.Subcommand{
		subcommand(Fetch, "Fetch the target branch into its remote-tracking ref", r.fetch),
		subcommand(Replay, "Replay an approved range onto a base and write the build ref", r.replay),
		subcommand(BasicCheck, "Run the check command on a commit in the build location", r.basicCheck),
		subcommand(Restore, "Restore a build location a basic check left behind", r.restore),
		subcommand(Push, "Push a merge segment's tip to a new remote branch", r.push),
		subcommand(Hold, "Write the ref that keeps a fixed segment reachable", r.hold),
		subcommand(Drop, "Delete the named build and fixed-segment refs", r.drop),
		subcommand(Sweep, "Delete every build and fixed-segment ref not kept", r.sweep),
	}
}

func subcommand(n Name, short string, action config.ClientAction) stepkit.Subcommand {
	spec := clientSpec(n)
	spec.Short = short
	return stepkit.Subcommand{Name: string(n), Spec: spec, Action: action}
}
