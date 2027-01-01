// Package tools implements port.Tools for the bundled git, ssh and platform
// CLIs on top of the root-time preparation of speed's sandbox backend.
package tools

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"

	"github.com/vislake/speed/pkg/sandbox"

	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
)

const (
	passwdName  = "deepflow"
	passwdShell = "/bin/sh"
	caFile      = exec.ProgramDir + "/etc/ca-certificates.crt"
)

var _ port.Tools = (*Tools)(nil)

// Tools declares the passwd entry and the links under sandbox.LinkDir that the
// bundled programs need, and gives the CA variables of every command.
type Tools struct {
	links []string
}

// New returns the Tools for the platform CLIs named clis. Each name must be a
// link name speed accepts, neither git nor ssh, and given once.
func New(clis []string) (*Tools, error) {
	links := []string{"git", "ssh"}
	for i, name := range clis {
		switch {
		case !linkName(name):
			return nil, fmt.Errorf("tools: CLI name %q is not one path segment", name)
		case name == "git" || name == "ssh":
			return nil, fmt.Errorf("tools: CLI name %q is a bundled program", name)
		case slices.Contains(clis[:i], name):
			return nil, fmt.Errorf("tools: CLI name %q is given twice", name)
		}
		links = append(links, name)
	}
	return &Tools{links: links}, nil
}

func linkName(name string) bool {
	return name != "" && name != "." && name != ".." && len(name) <= 255 &&
		!strings.ContainsFunc(name, func(r rune) bool { return r == '/' || unicode.IsControl(r) })
}

// Declare replaces d.Preparation with the passwd entry deepflow, home
// sandbox.ScratchDir and shell /bin/sh, and a link to exec.ProgramBinDir for
// git, ssh and each CLI, in that order.
func (t *Tools) Declare(d *sandbox.Declaration) error {
	if d == nil {
		return errors.New("tools: nil declaration")
	}
	links := make([]sandbox.Link, len(t.links))
	for i, name := range t.links {
		links[i] = sandbox.Link{Name: name, Target: exec.ProgramBinDir + "/" + name}
	}
	d.Preparation = sandbox.Preparation{
		Passwd: &sandbox.PasswdEntry{Name: passwdName, Home: sandbox.ScratchDir, Shell: passwdShell},
		Links:  links,
	}
	return nil
}

// Prepare returns nil: the backend writes the preparation before every start.
func (*Tools) Prepare(context.Context, string) error {
	return nil
}

// Env returns a new map that points GIT_SSL_CAINFO and SSL_CERT_FILE at the
// bundled CA file.
func (*Tools) Env() map[string]string {
	return map[string]string{"GIT_SSL_CAINFO": caFile, "SSL_CERT_FILE": caFile}
}

// Variables returns GIT_SSL_CAINFO and SSL_CERT_FILE.
func (*Tools) Variables() []string {
	return []string{"GIT_SSL_CAINFO", "SSL_CERT_FILE"}
}
