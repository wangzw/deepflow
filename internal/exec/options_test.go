package exec

import (
	"strconv"
	"strings"
	"testing"
)

func validOptions() Options {
	return Options{
		DataDir:          "/var/lib/deepflow",
		ProgramDir:       "/opt/deepflow-programs",
		ServiceDir:       "/var/lib/deepflow/service",
		ClaudeConfigDir:  "/var/lib/deepflow/claude",
		MemoryDir:        "/var/lib/deepflow/memory",
		SessionRecordDir: "/var/lib/deepflow/claude/projects",
		CredentialDir:    "/var/lib/deepflow/credentials",
		KnownHosts:       "/etc/deepflow/known_hosts",
		SSHAgent:         "ssh-agent",
		RunTokenPrefix:   "DEEPFLOW_RUN_TOKEN_",
		MountSources: []MountSource{
			{Name: "projects", Root: "/srv/projects", Projects: true},
			{Name: "programs", Root: "/opt/deepflow-programs"},
		},
	}
}

// TestOptionsValidate checks that each problem of Options is reported alone and
// that several are joined in one error.
func TestOptionsValidate(t *testing.T) {
	if err := validOptions().Validate(); err != nil {
		t.Fatalf("valid options: %v", err)
	}
	noAgent := validOptions()
	noAgent.SSHAgent, noAgent.KnownHosts, noAgent.RunTokenPrefix = "", "", ""
	if err := noAgent.Validate(); err != nil {
		t.Fatalf("no agent, no known hosts, no run-token prefix: %v", err)
	}

	cases := []struct {
		name   string
		mutate func(*Options)
		want   string
	}{
		{"DataDir missing", func(o *Options) { o.DataDir = "" }, "DataDir is required"},
		{"ProgramDir missing", func(o *Options) { o.ProgramDir = "" }, "ProgramDir is required"},
		{"ServiceDir missing", func(o *Options) { o.ServiceDir = "" }, "ServiceDir is required"},
		{"ClaudeConfigDir missing", func(o *Options) { o.ClaudeConfigDir = "" }, "ClaudeConfigDir is required"},
		{"CredentialDir missing", func(o *Options) { o.CredentialDir = "" }, "CredentialDir is required"},
		{"MemoryDir missing", func(o *Options) { o.MemoryDir = "" }, "MemoryDir is required"},
		{"MemoryDir relative", func(o *Options) { o.MemoryDir = "memory" }, "MemoryDir \"memory\" is not an absolute"},
		{"MemoryDir not clean", func(o *Options) { o.MemoryDir = "/var/lib/deepflow/memory/" }, "MemoryDir \"/var/lib/deepflow/memory/\" is not clean"},
		{"SessionRecordDir missing", func(o *Options) { o.SessionRecordDir = "" }, "SessionRecordDir is required"},
		{"SessionRecordDir relative", func(o *Options) { o.SessionRecordDir = "projects" }, "SessionRecordDir \"projects\" is not an absolute"},
		{"SessionRecordDir not clean", func(o *Options) { o.SessionRecordDir = "/var/lib/deepflow/claude/./projects" }, "SessionRecordDir \"/var/lib/deepflow/claude/./projects\" is not clean"},
		{"DataDir relative", func(o *Options) { o.DataDir = "data" }, "DataDir \"data\" is not an absolute"},
		{"ServiceDir not clean", func(o *Options) { o.ServiceDir = "/var/lib/../service" }, "ServiceDir \"/var/lib/../service\" is not clean"},
		{"KnownHosts relative", func(o *Options) { o.KnownHosts = "known_hosts" }, "KnownHosts \"known_hosts\" is not an absolute"},
		{"source name empty", func(o *Options) { o.MountSources[1].Name = "" }, "MountSources[1].Name is empty"},
		{"source name duplicate", func(o *Options) { o.MountSources[1].Name = "projects" }, "is not unique"},
		{"source root empty", func(o *Options) { o.MountSources[0].Root = "" }, "MountSources[0].Root is empty"},
		{"source root relative", func(o *Options) { o.MountSources[0].Root = "srv/projects" }, "MountSources[0].Root \"srv/projects\" is not an absolute"},
		{"source root not clean", func(o *Options) { o.MountSources[0].Root = "/srv//projects" }, "MountSources[0].Root \"/srv//projects\" is not clean"},
		{"no projects source", func(o *Options) { o.MountSources[0].Projects = false }, "no source with Projects set"},
		{"ProgramDir not a source root", func(o *Options) { o.ProgramDir = "/opt/other" }, "is not the root of a non-project mount source"},
		{"ProgramDir only a project source", func(o *Options) { o.MountSources[1].Root = "/opt/elsewhere" }, "is not the root of a non-project mount source"},
		{"RunTokenPrefix with a hyphen", func(o *Options) { o.RunTokenPrefix = "RUN-TOKEN-" }, "RunTokenPrefix \"RUN-TOKEN-\" is not a variable name"},
		{"RunTokenPrefix starting with a digit", func(o *Options) { o.RunTokenPrefix = "1RUN_" }, "RunTokenPrefix \"1RUN_\" is not a variable name"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			o := validOptions()
			o.MountSources = append([]MountSource(nil), o.MountSources...)
			c.mutate(&o)
			err := o.Validate()
			if err == nil {
				t.Fatal("want an error")
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Fatalf("error %q does not contain %q", err, c.want)
			}
			if n := len(strings.Split(err.Error(), "\n")); n != 1 {
				t.Fatalf("rule must fail alone, got %d problems: %v", n, err)
			}
		})
	}

	t.Run("two problems", func(t *testing.T) {
		o := validOptions()
		o.DataDir = ""
		o.CredentialDir = "relative"
		err := o.Validate()
		if err == nil || !strings.Contains(err.Error(), "DataDir is required") || !strings.Contains(err.Error(), "CredentialDir") {
			t.Fatalf("want both problems, got %v", err)
		}
	})

	for _, bad := range []string{"", "memory", "/var/lib/deepflow/memory/"} {
		t.Run("MemoryDir "+strconv.Quote(bad)+" with another problem", func(t *testing.T) {
			o := validOptions()
			o.MemoryDir = bad
			o.DataDir = ""
			err := o.Validate()
			if err == nil || !strings.Contains(err.Error(), "MemoryDir") || !strings.Contains(err.Error(), "DataDir is required") {
				t.Fatalf("want both problems, got %v", err)
			}
			if n := len(strings.Split(err.Error(), "\n")); n != 2 {
				t.Fatalf("want exactly two problems, got %d: %v", n, err)
			}
		})
	}
}
