package host

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/vislake/speed/pkg/config"
	"github.com/vislake/speed/pkg/core"
)

const (
	exitOK      = 0
	exitFailure = 1
	exitUsage   = 2

	defaultConfigElems = ".config/deepflow/config.yaml"
)

// cliError carries the exit code and the text of a failed command.
type cliError struct {
	code    int
	message string
}

func (e *cliError) Error() string { return e.message }

type serveParams struct {
	Config string `config:"config"`
}

type versionParams struct{}

// Main runs one command line and returns the exit code without exiting the
// process. args does not include the program name. Exit code 0 is success,
// help included, 1 is an invalid configuration, a failed host check or a
// startup failure, and 2 is a usage error.
func Main(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}
	if word := completionWord(args); word != "" {
		_, _ = fmt.Fprintf(stderr, "invalid command-line arguments: unknown command %q\n", word)
		return exitUsage
	}

	var speedOut bytes.Buffer
	acted := false
	app := newApp(args, &acted, &speedOut, stdout, stderr)

	if err := app.Execute(ctx); err != nil {
		var ce *cliError
		if errors.As(err, &ce) {
			if ce.message != "" {
				_, _ = fmt.Fprintln(stderr, ce.message)
			}
			return ce.code
		}
		_, _ = fmt.Fprintln(stderr, "invalid command-line arguments: "+err.Error())
		_, _ = io.WriteString(stderr, usageFor(ctx, args))
		return exitUsage
	}
	if acted {
		return exitOK
	}
	if helpRequested(args) {
		_, _ = stdout.Write(speedOut.Bytes())
		return exitOK
	}
	_, _ = fmt.Fprintln(stderr, "no command was given; usage:")
	_, _ = stderr.Write(speedOut.Bytes())
	return exitUsage
}

func newApp(args []string, acted *bool, speedOut *bytes.Buffer, stdout, stderr io.Writer) *config.App {
	var speedErr bytes.Buffer
	reg := core.New()
	reg.Register(config.Module())
	app := config.NewApp(reg).WithArgs(args...).WithStreams(speedOut, &speedErr).WithoutCompletion()
	root := app.Root()
	root.Describe("The deepflow service", "Drives software development work from a submitted requirement to landing and acceptance.")
	addServe(root, acted, stdout, stderr)
	addVersion(root, acted, stdout)
	return app
}

// usageFor returns the help text of the command the line names, or of the
// whole program when it names none.
func usageFor(ctx context.Context, args []string) string {
	help := []string{"--help"}
	if len(args) > 0 && (args[0] == "serve" || args[0] == "version") {
		help = []string{args[0], "--help"}
	}
	var out bytes.Buffer
	acted := false
	_ = newApp(help, &acted, &out, io.Discard, io.Discard).Execute(ctx)
	return out.String()
}

func addServe(root *config.Command, acted *bool, stdout, stderr io.Writer) {
	root.Sub("serve").Client(config.ClientSpec{
		Short: "Run the service in the foreground",
		Long: "Read and check the configuration file, then run the service in the foreground. " +
			"Without --config the file is <home>/" + defaultConfigElems + ".",
		Params: &serveParams{},
		Items: map[string]config.Item{
			"config": {
				Origins:     config.OriginFlag,
				FlagName:    "config",
				Placeholder: "FILE",
				Description: "Path of the configuration file",
			},
		},
	}, func(ctx context.Context, in config.Invocation) error {
		*acted = true
		var opts serveParams
		if err := in.Decode(&opts); err != nil {
			return &cliError{code: exitUsage, message: "invalid command-line arguments: " + err.Error()}
		}
		layer, err := config.InvocationLayer(in, "config")
		if err != nil {
			return &cliError{code: exitFailure, message: err.Error()}
		}
		path := opts.Config
		if layer == config.LayerCommandLine {
			if path == "" {
				return &cliError{code: exitUsage, message: "--config must not be empty"}
			}
		} else {
			home, homeErr := os.UserHomeDir()
			if homeErr != nil {
				return &cliError{code: exitFailure, message: "cannot find the default configuration file: the home directory is unknown (" + homeErr.Error() + "); give --config"}
			}
			path = filepath.Join(home, defaultConfigElems)
		}
		cfg, err := LoadConfig(ctx, path)
		if err != nil {
			return &cliError{code: exitFailure, message: err.Error()}
		}
		if err := runService(ctx, cfg, stdout, stderr); err != nil {
			return &cliError{code: exitFailure, message: "deepflow: " + err.Error()}
		}
		return nil
	})
}

func addVersion(root *config.Command, acted *bool, stdout io.Writer) {
	root.Sub("version").Client(config.ClientSpec{
		Short:  "Print the version",
		Long:   "Print the program name and version on one line.",
		Params: &versionParams{},
	}, func(context.Context, config.Invocation) error {
		*acted = true
		if _, err := fmt.Fprintln(stdout, "deepflow "+Version()); err != nil {
			return &cliError{code: exitFailure, message: "cannot write the version: " + err.Error()}
		}
		return nil
	})
}

// completionWord returns the first word of args when it names a completion
// command, which this program does not have.
func completionWord(args []string) string {
	if len(args) == 0 {
		return ""
	}
	switch args[0] {
	case "completion", "__complete", "__completeNoDesc":
		return args[0]
	}
	return ""
}

func helpRequested(args []string) bool {
	for _, arg := range args {
		switch arg {
		case "--":
			return false
		case "--help", "-h", "help":
			return true
		}
	}
	return false
}
