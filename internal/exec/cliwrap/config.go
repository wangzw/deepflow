// Package cliwrap is the platform CLI wrapper: installed as bin/<cli> in the program directory, it
// obtains the platform tokens for the CLI from their helpers and replaces itself with the real tool
// libexec/<cli>, the tokens in its environment. It imports only the standard library.
package cliwrap

import (
	"encoding/json"
	"io/fs"
	"path/filepath"
	"strings"
)

// ConfigPath is the file in a sandbox from which the wrapper reads its Config, encoded as JSON.
const ConfigPath = "/.speed-scratch/deepflow/cli-wrapper.json"

// Config says which tokens the wrapper obtains for each CLI. A missing file, content that is not a
// valid Config, or no entry for the CLI's name means no token is available.
type Config struct {
	// Tools maps a CLI name to the tokens of the platforms that CLI serves, obtained in order.
	Tools map[string][]Token `json:"tools"`
}

// Token is one platform's token for a CLI. Variable must be non-empty and contain neither '=' nor
// NUL; Helper must be an absolute path. A Token that breaks either rule makes the Config invalid.
type Token struct {
	// Variable is the environment variable that carries the token to the real tool.
	Variable string `json:"variable"`
	// Helper is the platform's token helper, run with no arguments and no standard input.
	Helper string `json:"helper"`
}

// tokensFor reads the Config at ConfigPath in root and returns the tokens for cli, or nil when none
// is available.
func tokensFor(root fs.FS, cli string) []Token {
	raw, err := fs.ReadFile(root, strings.TrimPrefix(ConfigPath, "/"))
	if err != nil {
		return nil
	}
	var c Config
	if json.Unmarshal(raw, &c) != nil {
		return nil
	}
	for _, list := range c.Tools {
		for _, t := range list {
			if t.Variable == "" || strings.ContainsAny(t.Variable, "=\x00") || !filepath.IsAbs(t.Helper) {
				return nil
			}
		}
	}
	return c.Tools[cli]
}
