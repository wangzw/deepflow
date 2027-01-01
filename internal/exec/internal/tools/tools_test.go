package tools

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/sandbox"

	"github.com/wangzw/deepflow/internal/exec"
)

// portableUserName is the passwd name form sandbox.PasswdEntry documents; speed
// exports no declaration check to run instead.
var portableUserName = regexp.MustCompile(`^[a-z_][a-z0-9_-]{0,31}$`)

func describe(p sandbox.Preparation) string {
	passwd := "<nil>"
	if p.Passwd != nil {
		passwd = fmt.Sprintf("%+v", *p.Passwd)
	}
	return fmt.Sprintf("passwd %s, links %+v", passwd, p.Links)
}

func newTools(t *testing.T, clis []string) *Tools {
	t.Helper()
	tl, err := New(clis)
	if err != nil {
		t.Fatalf("New(%q): %v", clis, err)
	}
	return tl
}

func TestToolsDeclare(t *testing.T) {
	tl := newTools(t, []string{"gh", "glab"})
	want := sandbox.Preparation{
		Passwd: &sandbox.PasswdEntry{Name: "deepflow", Home: sandbox.ScratchDir, Shell: "/bin/sh"},
		Links: []sandbox.Link{
			{Name: "git", Target: exec.ProgramBinDir + "/git"},
			{Name: "ssh", Target: exec.ProgramBinDir + "/ssh"},
			{Name: "gh", Target: exec.ProgramBinDir + "/gh"},
			{Name: "glab", Target: exec.ProgramBinDir + "/glab"},
		},
	}
	d := sandbox.Declaration{
		IdempotencyKey: "key",
		Image:          "debian:stable-slim",
		User:           sandbox.User{UID: 1000, GID: 1000},
		Mounts:         []sandbox.Mount{{Source: "programs", Target: exec.ProgramDir, ReadOnly: true}},
		Env:            map[string]string{"PATH": exec.ProgramBinDir + ":/usr/bin"},
		Labels:         map[string]string{"owner": "exec"},
		Preparation:    sandbox.Preparation{Links: []sandbox.Link{{Name: "stale", Target: "/stale"}}},
	}
	before := d
	if err := tl.Declare(&d); err != nil {
		t.Fatalf("Declare: %v", err)
	}
	if !reflect.DeepEqual(d.Preparation, want) {
		t.Fatalf("Preparation = %s, want %s", describe(d.Preparation), describe(want))
	}
	rest := d
	rest.Preparation = before.Preparation
	if !reflect.DeepEqual(rest, before) {
		t.Errorf("Declare changed fields other than Preparation: %+v, was %+v", rest, before)
	}

	e := d.Preparation.Passwd
	if !portableUserName.MatchString(e.Name) {
		t.Errorf("passwd name %q is not a portable user name", e.Name)
	}
	for _, p := range []string{e.Home, e.Shell} {
		if !path.IsAbs(p) || path.Clean(p) != p || strings.Contains(p, ":") {
			t.Errorf("passwd path %q is not a clean absolute path without a colon", p)
		}
	}
	for _, l := range d.Preparation.Links {
		if path.Clean(l.Target) != l.Target || path.Dir(l.Target) != exec.ProgramBinDir {
			t.Errorf("link %q target %q is not a clean path directly below %s", l.Name, l.Target, exec.ProgramBinDir)
		}
	}

	first := d.Preparation
	if err := tl.Declare(&d); err != nil {
		t.Fatalf("second Declare: %v", err)
	}
	if !reflect.DeepEqual(d.Preparation, want) {
		t.Errorf("second Declare: Preparation = %s, want %s", describe(d.Preparation), describe(want))
	}
	d.Preparation.Passwd.Name = "changed"
	d.Preparation.Links[0].Target = "/changed"
	if !reflect.DeepEqual(first, want) {
		t.Errorf("two Declare calls share a preparation: first became %s", describe(first))
	}

	var fresh sandbox.Declaration
	if err := newTools(t, nil).Declare(&fresh); err != nil {
		t.Fatalf("Declare without CLIs: %v", err)
	}
	if got, wantLinks := fresh.Preparation.Links, want.Links[:2]; !slices.Equal(got, wantLinks) {
		t.Errorf("without CLIs: links = %+v, want %+v", got, wantLinks)
	}

	if err := tl.Declare(nil); err == nil {
		t.Errorf("Declare(nil) = nil, want an error")
	}
}

func TestToolsEnvAndVariables(t *testing.T) {
	tl := newTools(t, []string{"gh"})
	ca := exec.ProgramDir + "/etc/ca-certificates.crt"
	want := map[string]string{"GIT_SSL_CAINFO": ca, "SSL_CERT_FILE": ca}

	env := tl.Env()
	if !maps.Equal(env, want) {
		t.Fatalf("Env() = %v, want %v", env, want)
	}
	env["SSL_CERT_FILE"] = "/changed"
	env["EXTRA"] = "x"
	if got := tl.Env(); !maps.Equal(got, want) {
		t.Errorf("Env() after changing an earlier result = %v, want %v", got, want)
	}

	wantVars := slices.Sorted(maps.Keys(want))
	vars := tl.Variables()
	if !slices.Equal(vars, wantVars) {
		t.Fatalf("Variables() = %q, want %q", vars, wantVars)
	}
	vars[0] = "CHANGED"
	if got := tl.Variables(); !slices.Equal(got, wantVars) {
		t.Errorf("Variables() after changing an earlier result = %q, want %q", got, wantVars)
	}

	rel, ok := strings.CutPrefix(ca, exec.ProgramDir+"/")
	if !ok {
		t.Fatalf("CA file %q is not below %s", ca, exec.ProgramDir)
	}
	script, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "tools", "bundle.sh"))
	if err != nil {
		t.Fatalf("read tools/bundle.sh: %v", err)
	}
	for _, written := range []string{"/out/" + rel, `"$dir/` + rel + `"`} {
		if !strings.Contains(string(script), written) {
			t.Errorf("tools/bundle.sh does not mention %s, the CA file Env points at", written)
		}
	}
}

func TestToolsRejectsBadCLINames(t *testing.T) {
	long := strings.Repeat("a", 256)
	for _, tc := range []struct {
		name string
		clis []string
		bad  string
	}{
		{"empty", []string{""}, ""},
		{"dot", []string{"."}, "."},
		{"dot dot", []string{".."}, ".."},
		{"slash", []string{"bin/gh"}, "bin/gh"},
		{"nul", []string{"g\x00h"}, "g\x00h"},
		{"line feed", []string{"gh\n"}, "gh\n"},
		{"delete", []string{"g\x7fh"}, "g\x7fh"},
		{"c1 control", []string{"g\u0085h"}, "g\u0085h"},
		{"too long", []string{long}, long},
		{"git", []string{"gh", "git"}, "git"},
		{"ssh", []string{"ssh"}, "ssh"},
		{"duplicate", []string{"gh", "glab", "gh"}, "gh"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := New(tc.clis)
			if err == nil {
				t.Fatalf("New(%q) = %v, want an error", tc.clis, got)
			}
			if got != nil {
				t.Errorf("New(%q) returned Tools with its error", tc.clis)
			}
			if !strings.Contains(err.Error(), strconv.Quote(tc.bad)) {
				t.Errorf("New(%q) error %q does not name %q", tc.clis, err, tc.bad)
			}
		})
	}

	accepted := []string{"glab", "tea", "a b", strings.Repeat("a", 255)}
	var d sandbox.Declaration
	if err := newTools(t, accepted).Declare(&d); err != nil {
		t.Fatalf("Declare: %v", err)
	}
	names := make([]string, 0, len(d.Preparation.Links))
	for _, l := range d.Preparation.Links {
		names = append(names, l.Name)
	}
	if want := append([]string{"git", "ssh"}, accepted...); !slices.Equal(names, want) {
		t.Errorf("links = %q, want %q", names, want)
	}
}

func TestToolsPrepareDoesNothing(t *testing.T) {
	tl := newTools(t, []string{"gh"})
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	for _, ctx := range []context.Context{t.Context(), cancelled} {
		if err := tl.Prepare(ctx, "backend-1"); err != nil {
			t.Errorf("Prepare = %v, want nil", err)
		}
	}
}
