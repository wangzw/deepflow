package cred

import (
	"encoding/json"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/credential/delivery"

	"github.com/wangzw/deepflow/internal/exec/cliwrap"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
)

// deliveredWrapperConfig returns the wrapper configuration file of p as the
// sandbox gets it: the template holds no reference, so rendering only
// unescapes $$.
func deliveredWrapperConfig(t *testing.T, p delivery.Plan) cliwrap.Config {
	t.Helper()
	var found []delivery.Item
	for _, it := range p.Items {
		if it.File != nil && it.File.Path == cliwrap.ConfigPath {
			found = append(found, it)
		}
	}
	if len(found) != 1 {
		t.Fatalf("plan has %d items at %s, want 1", len(found), cliwrap.ConfigPath)
	}
	var cfg cliwrap.Config
	if err := json.Unmarshal([]byte(strings.ReplaceAll(found[0].Value, "$$", "$")), &cfg); err != nil {
		t.Fatalf("the delivered file is not a cliwrap.Config: %v", err)
	}
	return cfg
}

// TestWrapperConfig checks the delivered wrapper configuration: one entry per
// CLI, tokens in address order, each helper a plain helper of the plan, and
// the wrapper's validity rules.
func TestWrapperConfig(t *testing.T) {
	in := planInputs{platforms: []port.Platform{
		{Address: "https://ghe.example", Credential: "c-ghe", CLI: "gh", TokenEnv: "GHE_TOKEN"},
		{Address: "https://github.com", Credential: "c-gh", CLI: "gh", TokenEnv: "GH_TOKEN"},
		{Address: "https://gitlab.example", Credential: "c-gl", CLI: "glab", TokenEnv: "GITLAB_TOKEN"},
		{Address: "https://plain.example", Credential: "c-pl"},
		{Address: "https://slash.example", Credential: "c-sl", CLI: "bin/gh", TokenEnv: "SL_TOKEN"},
		{Address: "https://badvar.example", Credential: "c-bv", CLI: "gh", TokenEnv: "BAD-VAR"},
	}}
	b := mustBuild(t, in)
	cfg := deliveredWrapperConfig(t, b.plan)
	want := cliwrap.Config{Tools: map[string][]cliwrap.Token{
		"gh": {
			{Variable: "GHE_TOKEN", Helper: scratch + "token/ghe.example/helper"},
			{Variable: "GH_TOKEN", Helper: scratch + "token/github.com/helper"},
		},
		"glab": {{Variable: "GITLAB_TOKEN", Helper: scratch + "token/gitlab.example/helper"}},
	}}
	if got, wantJSON := jsonOf(t, cfg), jsonOf(t, want); got != wantJSON {
		t.Errorf("configuration = %s\nwant %s", got, wantJSON)
	}
	for cli, tokens := range cfg.Tools {
		for _, tok := range tokens {
			if tok.Variable == "" || strings.ContainsAny(tok.Variable, "=\x00") || !filepath.IsAbs(tok.Helper) {
				t.Errorf("%s: token %+v breaks the wrapper's rules", cli, tok)
			}
			h := helperAt(b.plan, tok.Helper)
			if h == nil || h.Protocol != protocolPlain {
				t.Errorf("%s: helper %s is not a plain helper of the plan", cli, tok.Helper)
			}
		}
	}
	if len(b.leftOut) != 0 {
		t.Errorf("left out = %+v, want none", b.leftOut)
	}

	t.Run("always present", func(t *testing.T) {
		cfg := deliveredWrapperConfig(t, mustBuild(t, planInputs{}).plan)
		if cfg.Tools == nil || len(cfg.Tools) != 0 {
			t.Errorf("tools = %#v, want an empty object", cfg.Tools)
		}
	})

	t.Run("dollar sign", func(t *testing.T) {
		dollar := mustBuild(t, planInputs{platforms: []port.Platform{
			{Address: "https://github.com", Credential: "c-gh", CLI: "g$h", TokenEnv: "GH_TOKEN"},
		}})
		var text string
		for _, it := range dollar.plan.Items {
			if it.File != nil && it.File.Path == cliwrap.ConfigPath {
				text = it.Value
			}
		}
		if !strings.Contains(text, `"g$$h"`) || strings.Contains(strings.ReplaceAll(text, "$$", ""), "$") {
			t.Errorf("template %q does not double every $", text)
		}
		if got := deliveredWrapperConfig(t, dollar.plan); len(got.Tools["g$h"]) != 1 {
			t.Errorf("rendered configuration = %+v, want an entry for g$h", got)
		}
	})

	t.Run("record follows the file", func(t *testing.T) {
		other := in
		other.platforms = slices.Clone(in.platforms)
		other.platforms[0].TokenEnv = "GHE_OTHER_TOKEN"
		if mustBuild(t, other).record.Digest == b.record.Digest {
			t.Error("the record digest does not change with the wrapper configuration")
		}
	})
}

// TestWrapperConfigDuplicates checks that a second platform with the same CLI
// and token variable gets no entry and is reported, while its git route and
// plain helper stay.
func TestWrapperConfigDuplicates(t *testing.T) {
	b := mustBuild(t, planInputs{platforms: []port.Platform{
		{Address: "https://a.example", Credential: "c-a", CLI: "gh", TokenEnv: "GH_TOKEN"},
		{Address: "https://b.example", Credential: "c-b", CLI: "gh", TokenEnv: "GH_TOKEN"},
		{Address: "https://c.example", Credential: "c-c", CLI: "gh", TokenEnv: "GHC_TOKEN"},
		{Address: "https://d.example", Credential: "c-d", CLI: "glab", TokenEnv: "GH_TOKEN"},
	}})
	cfg := deliveredWrapperConfig(t, b.plan)
	want := cliwrap.Config{Tools: map[string][]cliwrap.Token{
		"gh": {
			{Variable: "GH_TOKEN", Helper: scratch + "token/a.example/helper"},
			{Variable: "GHC_TOKEN", Helper: scratch + "token/c.example/helper"},
		},
		"glab": {{Variable: "GH_TOKEN", Helper: scratch + "token/d.example/helper"}},
	}}
	if got, wantJSON := jsonOf(t, cfg), jsonOf(t, want); got != wantJSON {
		t.Errorf("configuration = %s\nwant %s", got, wantJSON)
	}
	if len(b.leftOut) != 1 || b.leftOut[0].address != "https://b.example" ||
		!strings.Contains(b.leftOut[0].reason, "GH_TOKEN") {
		t.Errorf("left out = %+v, want https://b.example with the variable in the reason", b.leftOut)
	}
	if helperAt(b.plan, scratch+"token/b.example/helper") == nil || !slices.Contains(routeHosts(b.plan), "b.example") {
		t.Error("the platform lost its git route or plain helper")
	}
	if len(b.platforms) != 4 {
		t.Errorf("kept platforms = %d, want 4", len(b.platforms))
	}
}
