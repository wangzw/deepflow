package runner

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/agent/results"
	"github.com/wangzw/deepflow/internal/base/ids"
)

func TestLaunchConfig(t *testing.T) {
	g := newRig(t)
	project := ids.New[ids.ProjectID]()
	g.external.addProject(project, port.ProjectDirs{Root: "/srv/p/root", Memory: "/srv/p/memory"}, "")
	s := testSettings()
	cache := map[string]string{
		"XDG_CACHE_HOME":   "/srv/p/root/.workflow/cache",
		"GOMODCACHE":       "/srv/p/root/.workflow/cache/go-mod",
		"npm_config_cache": "/srv/p/root/.workflow/cache/npm",
	}
	projectMounts := []port.Mount{
		{Host: "/srv/p/root", Sandbox: "/srv/p/root"},
		{Host: "/srv/p/memory", Sandbox: "/srv/p/memory"},
		{Host: s.ClaudeConfigDir, Sandbox: s.ClaudeConfigDir},
	}
	tests := []struct {
		name  string
		owner agent.Owner
		image string
		want  port.LaunchConfig
	}{
		{
			"engineer",
			agent.Owner{Project: project, Item: ids.New[ids.ItemID]()},
			"",
			port.LaunchConfig{Image: s.DefaultImage, Mounts: projectMounts, WorkDir: "/srv/p/root", MemoryDir: "/srv/p/memory", Env: cache},
		},
		{
			"project assistant with an image",
			agent.Owner{Project: project, Conversation: ids.New[ids.ConversationID]()},
			"custom:1",
			port.LaunchConfig{Image: "custom:1", Mounts: projectMounts, WorkDir: "/srv/p/root", MemoryDir: "/srv/p/memory", Env: cache},
		},
		{
			"global assistant",
			agent.Owner{Conversation: ids.New[ids.ConversationID]()},
			"",
			port.LaunchConfig{
				Image: s.DefaultImage,
				Mounts: []port.Mount{
					{Host: s.ServiceDir, Sandbox: s.ServiceDir},
					{Host: s.ServiceMemoryDir, Sandbox: s.ServiceMemoryDir},
					{Host: s.ClaudeConfigDir, Sandbox: s.ClaudeConfigDir},
				},
				WorkDir: s.ServiceDir, MemoryDir: s.ServiceMemoryDir,
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := g.r.launchConfig(g.ctx, tc.owner, tc.image)
			if err != nil {
				t.Fatal(err)
			}
			if got.Image != tc.want.Image || got.WorkDir != tc.want.WorkDir || got.MemoryDir != tc.want.MemoryDir {
				t.Errorf("launchConfig = %+v; want image, work dir and memory dir of %+v", got, tc.want)
			}
			if !slices.Equal(got.Mounts, tc.want.Mounts) {
				t.Errorf("mounts = %+v; want %+v", got.Mounts, tc.want.Mounts)
			}
			if !maps.Equal(got.Env, tc.want.Env) {
				t.Errorf("env = %v; want %v", got.Env, tc.want.Env)
			}
		})
	}

	t.Run("unknown project", func(t *testing.T) {
		_, err := g.r.launchConfig(g.ctx, agent.Owner{Project: ids.New[ids.ProjectID](), Item: ids.New[ids.ItemID]()}, "")
		if !errors.Is(err, agent.ErrInvalidRequest) {
			t.Errorf("launchConfig = %v; want ErrInvalidRequest", err)
		}
	})
	t.Run("directories failure", func(t *testing.T) {
		boom := errors.New("external down: /var/lib/x")
		g.external.fail("ProjectDirs", boom)
		_, err := g.r.launchConfig(g.ctx, agent.Owner{Project: project, Item: ids.New[ids.ItemID]()}, "")
		if !errors.Is(err, boom) || errors.Is(err, agent.ErrInvalidRequest) {
			t.Errorf("launchConfig = %v; want the external failure, not ErrInvalidRequest", err)
		}
		if err != nil && strings.Contains(err.Error(), "/var/lib") {
			t.Errorf("error %q holds the raw text", err)
		}
	})
}

func TestFirstInputText(t *testing.T) {
	session, run := ids.New[ids.SessionID](), ids.New[ids.RunID]()
	path := messageFilePath("/srv/p/root", session, run)
	want := "/srv/p/root/.workflow/sessions/" + string(session) + "/" + string(run) + "/message.md"
	if path != want {
		t.Errorf("messageFilePath = %q; want %q", path, want)
	}
	if got := firstInputText(path); got != "Read the message file at "+path+" and follow it." {
		t.Errorf("firstInputText = %q", got)
	}
	if firstInputText(path) != firstInputText(messageFilePath("/srv/p/root", session, run)) {
		t.Error("the same path gives different texts")
	}
	other := messageFilePath("/srv/p/root", session, ids.New[ids.RunID]())
	if firstInputText(other) == firstInputText(path) {
		t.Error("different paths give one text")
	}
	if dir := runDir("/srv/p/root", session, run); dir != strings.TrimSuffix(want, "/message.md") {
		t.Errorf("runDir = %q", dir)
	}
}

func TestRunLaunchDeterministic(t *testing.T) {
	g := newRig(t)
	session, run := ids.New[ids.SessionID](), ids.New[ids.RunID]()
	spec := runLaunchSpec{
		Kind: agent.KindEngineer, Session: session, Run: run, Brief: "brief text",
		Config: port.LaunchConfig{WorkDir: "/srv/p/root", MemoryDir: "/srv/p/memory"},
	}
	first, err := g.r.runLaunch(spec).Command()
	if err != nil {
		t.Fatal(err)
	}
	second, err := g.r.runLaunch(spec).Command()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(first.Args, second.Args) || !maps.Equal(first.Env, second.Env) {
		t.Error("the same inputs give different commands")
	}
	if first.Env["DEEPFLOW_RUN_ID"] != string(run) {
		t.Errorf("DEEPFLOW_RUN_ID = %q; want %q", first.Env["DEEPFLOW_RUN_ID"], run)
	}
	if want := runDir("/srv/p/root", session, run); first.Env[results.RunDirEnv] != want {
		t.Errorf("%s = %q; want %q", results.RunDirEnv, first.Env[results.RunDirEnv], want)
	}
	all := strings.Join(first.Args, "\x00") + "\x00" + strings.Join(slices.Collect(maps.Values(first.Env)), "\x00")
	s := testSettings()
	for _, want := range []string{s.MCPURL, s.TelemetryURL, s.ClaudeConfigDir, "/srv/p/memory", tokenVariable(run), "--session-id\x00" + string(session)} {
		if !strings.Contains(all, want) {
			t.Errorf("command line lacks %q", want)
		}
	}
	for _, v := range first.Env {
		if strings.Contains(v, "dfr_") {
			t.Errorf("environment holds token-like value %q", v)
		}
	}
	spec.Resume = true
	resumed, err := g.r.runLaunch(spec).Command()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(strings.Join(resumed.Args, "\x00"), "--resume\x00"+string(session)) {
		t.Error("a resume does not use --resume")
	}
}

func TestSessionIDFromKey(t *testing.T) {
	id := sessionIDFromKey("tenant-a", "key-1")
	if _, err := ids.Parse[ids.SessionID](string(id)); err != nil {
		t.Fatalf("id %q does not parse: %v", id, err)
	}
	if id != sessionIDFromKey("tenant-a", "key-1") {
		t.Error("the same tenant and key give different ids")
	}
	if sessionIDFromKey("tenant-b", "key-1") == id || sessionIDFromKey("tenant-a", "key-2") == id {
		t.Error("another tenant or key gives the same id")
	}
	if sessionIDFromKey("tenant-a1", "key") == sessionIDFromKey("tenant-a", "1key") {
		t.Error("tenant and key are not separated")
	}
	s := string(id)
	if s[14] != '8' || !strings.ContainsRune("89ab", rune(s[19])) {
		t.Errorf("id %q lacks the version 8 and variant bits", s)
	}
}
