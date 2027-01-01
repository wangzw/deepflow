package stepkit

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/vislake/speed/pkg/config"
	"github.com/vislake/speed/pkg/core"
)

// ProgramName is the name of the bundled step program.
const ProgramName = "deepflow-step"

const listName = "list"

// reservedNames cannot name a subcommand: list is built in, help and completion are words
// of the command-line library.
var reservedNames = []string{listName, "help", "completion"}

// Subcommand is one script step: the word that selects it, what it accepts, and what it does.
type Subcommand struct {
	Name   string
	Spec   config.ClientSpec
	Action config.ClientAction
}

// Main runs the step program over args, which exclude the program name, and returns the
// process exit code.
func Main(ctx context.Context, subcommands []Subcommand, args []string, stdout, stderr io.Writer) int {
	if err := checkNames(subcommands); err != nil {
		_, _ = fmt.Fprintln(stderr, ProgramName+":", err)
		return int(ExitStepError)
	}
	sorted := slices.Clone(subcommands)
	slices.SortFunc(sorted, func(a, b Subcommand) int { return strings.Compare(a.Name, b.Name) })

	reg := core.New()
	reg.Register(config.Module())
	app := config.NewApp(reg).WithArgs(args...).WithStreams(stdout, stderr).WithoutCompletion()

	app.Root().Sub(listName).Client(
		config.ClientSpec{Short: "List the registered subcommands", Params: &struct{}{}},
		func(context.Context, config.Invocation) error {
			for _, s := range sorted {
				if _, err := fmt.Fprintf(stdout, "%s\t%s\n", s.Name, s.Spec.Short); err != nil {
					return err
				}
			}
			return nil
		},
	)
	for _, s := range sorted {
		spec := s.Spec
		if spec.Params == nil {
			spec.Params = &struct{}{}
		}
		app.Root().Sub(s.Name).Client(spec, guarded(s))
	}

	err := app.Execute(ctx)
	if err == nil {
		return int(ExitOK)
	}
	return int(ExitCodeOf(err))
}

func checkNames(subcommands []Subcommand) error {
	seen := make(map[string]bool, len(subcommands))
	for _, s := range subcommands {
		switch {
		case s.Name == "":
			return errors.New("a subcommand has an empty name")
		case slices.Contains(reservedNames, s.Name):
			return fmt.Errorf("subcommand name %q is reserved", s.Name)
		case seen[s.Name]:
			return fmt.Errorf("subcommand %q is registered twice", s.Name)
		case s.Action == nil:
			return fmt.Errorf("subcommand %q has no action", s.Name)
		}
		seen[s.Name] = true
	}
	return nil
}

func guarded(s Subcommand) config.ClientAction {
	return func(ctx context.Context, in config.Invocation) (err error) {
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("subcommand %s panicked: %v", s.Name, r)
			}
		}()
		return s.Action(ctx, in)
	}
}
