package cred

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/credential/delivery"

	"github.com/wangzw/deepflow/internal/exec/internal/port"
)

const scratch = "/.speed-scratch/deepflow/"

func twoPlatforms() []port.Platform {
	return []port.Platform{
		{Address: "https://github.com", Credential: "cred-gh", CLI: "gh", TokenEnv: "GH_TOKEN"},
		{Address: "https://GHE.Example:8443/", Credential: "cred-ghe", CLI: "gh", TokenEnv: "GH_ENTERPRISE_TOKEN"},
	}
}

func fullInputs() planInputs {
	return planInputs{
		platforms:  twoPlatforms(),
		signing:    "cred-sign",
		knownHosts: []byte("github.com ssh-ed25519 AAAAC3Nza\n"),
		named:      map[string]string{"NPM_TOKEN": "cred-npm", "API_KEY": "cred-api"},
	}
}

func mustBuild(t *testing.T, in planInputs) builtPlan {
	t.Helper()
	b, err := buildPlan(in)
	if err != nil {
		t.Fatalf("buildPlan: %v", err)
	}
	return b
}

func jsonOf(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	return string(b)
}

func wantItems(t *testing.T, got, want []delivery.Item) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("%d items, want %d", len(got), len(want))
	}
	for i := range max(len(got), len(want)) {
		switch {
		case i >= len(got):
			t.Errorf("item %d missing, want %s", i, jsonOf(t, want[i]))
		case i >= len(want):
			t.Errorf("item %d = %s, want none", i, jsonOf(t, got[i]))
		case !reflect.DeepEqual(got[i], want[i]):
			t.Errorf("item %d = %s\nwant %s", i, jsonOf(t, got[i]), jsonOf(t, want[i]))
		}
	}
}

func helperAt(p delivery.Plan, path string) *delivery.HelperTarget {
	for _, it := range p.Items {
		if it.Helper != nil && it.Helper.Path == path {
			return it.Helper
		}
	}
	return nil
}

func envItem(p delivery.Plan, name string) (delivery.Item, bool) {
	for _, it := range p.Items {
		if it.Env == name {
			return it, true
		}
	}
	return delivery.Item{}, false
}

func routeHosts(p delivery.Plan) []string {
	var hosts []string
	if h := helperAt(p, scratch+"git-credential"); h != nil {
		for _, r := range h.Routes {
			hosts = append(hosts, r.Host)
		}
	}
	return hosts
}

const wrapperConfigFile = scratch + "cli-wrapper.json"

func emptyWrapperItem() delivery.Item {
	return delivery.Item{File: &delivery.FileTarget{Path: wrapperConfigFile}, Value: `{"tools":{}}`}
}

// withoutWrapperItem returns the JSON of p's items except the wrapper
// configuration file.
func withoutWrapperItem(t *testing.T, p delivery.Plan) string {
	t.Helper()
	var items []delivery.Item
	for _, it := range p.Items {
		if it.File == nil || it.File.Path != wrapperConfigFile {
			items = append(items, it)
		}
	}
	return jsonOf(t, items)
}

func gitEnvItems() []delivery.Item {
	return []delivery.Item{
		{Env: "GIT_CONFIG_COUNT", Value: "2"},
		{Env: "GIT_CONFIG_KEY_0", Value: "credential.helper"},
		{Env: "GIT_CONFIG_VALUE_0", Value: ""},
		{Env: "GIT_CONFIG_KEY_1", Value: "credential.helper"},
		{Env: "GIT_CONFIG_VALUE_1", Value: scratch + "git-credential"},
		{Env: "GIT_SSH_COMMAND", Value: "/opt/deepflow/bin/ssh -o UserKnownHostsFile=" + scratch +
			"known_hosts -o StrictHostKeyChecking=yes -o BatchMode=yes"},
	}
}

// TestPlanLayout checks the full plan of two platforms, a signing credential
// and two named credentials against the fixed in-sandbox layout.
func TestPlanLayout(t *testing.T) {
	b := mustBuild(t, fullInputs())
	tokenSlots := func(id string) map[string]string {
		return map[string]string{"username": "${token-" + id + ".username}", "password": "${token-" + id + ".password}"}
	}
	plain := func(host, id string) delivery.Item {
		return delivery.Item{Helper: &delivery.HelperTarget{
			Path: scratch + "token/" + host + "/helper", Protocol: "plain",
			Routes: []delivery.Route{{Slots: map[string]string{"value": "${token-" + id + ".password}"}}},
		}}
	}
	want := delivery.Plan{
		Use: map[string]credential.Use{
			"token-cred-ghe":    {Credential: "cred-ghe"},
			"token-cred-gh":     {Credential: "cred-gh"},
			"signing-cred-sign": {Credential: "cred-sign"},
			"named-API_KEY":     {Credential: "cred-api"},
			"named-NPM_TOKEN":   {Credential: "cred-npm"},
		},
		Items: slices.Concat([]delivery.Item{
			{Helper: &delivery.HelperTarget{Path: scratch + "git-credential", Protocol: "git-credential", Routes: []delivery.Route{
				{Host: "ghe.example:8443", Slots: tokenSlots("cred-ghe")},
				{Host: "github.com", Slots: tokenSlots("cred-gh")},
			}}},
			plain("ghe.example:8443", "cred-ghe"),
			plain("github.com", "cred-gh"),
			{Helper: &delivery.HelperTarget{
				Path: scratch + "ssh-sign", Protocol: "ssh-agent", Socket: scratch + "ssh.sock",
				Routes: []delivery.Route{{Slots: map[string]string{"key": "${signing-cred-sign.key}"}}},
			}},
			{File: &delivery.FileTarget{Path: scratch + "known_hosts"}, Value: "github.com ssh-ed25519 AAAAC3Nza\n"},
			{File: &delivery.FileTarget{Path: wrapperConfigFile}, Value: `{"tools":{"gh":[` +
				`{"variable":"GH_ENTERPRISE_TOKEN","helper":"` + scratch + `token/ghe.example:8443/helper"},` +
				`{"variable":"GH_TOKEN","helper":"` + scratch + `token/github.com/helper"}]}}`},
		}, gitEnvItems(), []delivery.Item{
			{Env: "SSH_AUTH_SOCK", Value: "${socket(" + scratch + "ssh-sign)}"},
			{Env: "API_KEY", Value: "${named-API_KEY.value}"},
			{Env: "NPM_TOKEN", Value: "${named-NPM_TOKEN.value}"},
		}),
	}
	wantItems(t, b.plan.Items, want.Items)
	if !reflect.DeepEqual(b.plan.Use, want.Use) {
		t.Errorf("Use = %v, want %v", b.plan.Use, want.Use)
	}
	if !reflect.DeepEqual(b.plan, want) {
		t.Errorf("plan = %s\nwant %s", jsonOf(t, b.plan), jsonOf(t, want))
	}
	if wantArgv := []string{scratch + "ssh-sign", "serve"}; !slices.Equal(b.signer, wantArgv) {
		t.Errorf("signer = %q, want %q", b.signer, wantArgv)
	}
	wantAliases := map[string]string{
		"token-cred-ghe": "cred-ghe", "token-cred-gh": "cred-gh", "signing-cred-sign": "cred-sign",
		"named-API_KEY": "cred-api", "named-NPM_TOKEN": "cred-npm",
	}
	if !maps.Equal(b.record.Aliases, wantAliases) {
		t.Errorf("record aliases = %v, want %v", b.record.Aliases, wantAliases)
	}
	if wantNamed := map[string]string{"API_KEY": "cred-api", "NPM_TOKEN": "cred-npm"}; !maps.Equal(b.record.Named, wantNamed) {
		t.Errorf("record named = %v, want %v", b.record.Named, wantNamed)
	}
	wantKept := []keptPlatform{
		{address: "https://GHE.Example:8443/", helper: scratch + "token/ghe.example:8443/helper", cli: "gh", tokenEnv: "GH_ENTERPRISE_TOKEN"},
		{address: "https://github.com", helper: scratch + "token/github.com/helper", cli: "gh", tokenEnv: "GH_TOKEN"},
	}
	if !slices.Equal(b.platforms, wantKept) {
		t.Errorf("kept platforms = %+v, want %+v", b.platforms, wantKept)
	}
	if len(b.leftOut) != 0 {
		t.Errorf("left out = %+v, want none", b.leftOut)
	}

	names, prefixes := ownVariables()
	for _, it := range b.plan.Items {
		if it.Env == "" {
			continue
		}
		own := slices.Contains(names, it.Env) ||
			slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(it.Env, p) })
		if _, named := b.record.Named[it.Env]; own == named {
			t.Errorf("variable %s: in Variables() = %v, named = %v", it.Env, own, named)
		}
	}
}

// TestPlanGitRoutesCarryHost checks that every git-credential route names the
// lowercase host of its platform's address, port kept, and that the platform's
// plain helper path carries the same host.
func TestPlanGitRoutesCarryHost(t *testing.T) {
	cases := []struct{ address, host string }{
		{"https://GHE.Example:8443", "ghe.example:8443"},
		{"https://github.com/", "github.com"},
		{"https://oauth@Git.Example.COM/org/repo.git", "git.example.com"},
		{"http://host.example:80/a?b=c#d", "host.example:80"},
		{"https://[2001:DB8::1]:8443/", "[2001:db8::1]:8443"},
	}
	var all []port.Platform
	for i, c := range cases {
		p := port.Platform{Address: c.address, Credential: "cred-" + string(rune('a'+i))}
		all = append(all, p)
		t.Run(c.address, func(t *testing.T) {
			b := mustBuild(t, planInputs{platforms: []port.Platform{p}})
			if got := routeHosts(b.plan); !slices.Equal(got, []string{c.host}) {
				t.Errorf("route hosts = %q, want %q", got, []string{c.host})
			}
			if helperAt(b.plan, scratch+"token/"+c.host+"/helper") == nil {
				t.Errorf("no plain helper at token/%s/helper", c.host)
			}
		})
	}
	b := mustBuild(t, planInputs{platforms: all})
	hosts := routeHosts(b.plan)
	if len(hosts) != len(cases) {
		t.Fatalf("route hosts = %q, want %d", hosts, len(cases))
	}
	for _, h := range hosts {
		if h == "" || h != strings.ToLower(h) || strings.ContainsAny(h, "/@") {
			t.Errorf("route host %q is empty, not lowercase, or holds a scheme, path or user", h)
		}
	}
}

// TestPlanLeavesOutPlatforms checks each rule that leaves a platform's token
// out of the plan, and the rules that keep its token but give it no wrapper
// entry, with the rest of the plan unchanged.
func TestPlanLeavesOutPlatforms(t *testing.T) {
	good := port.Platform{Address: "https://github.com", Credential: "cred-gh", CLI: "gh", TokenEnv: "GH_TOKEN"}
	alone := mustBuild(t, planInputs{platforms: []port.Platform{good}, signing: "cred-sign"})

	leftOut := []struct {
		name   string
		p      port.Platform
		reason string
	}{
		{"no credential", port.Platform{Address: "https://ghe.example", Unavailable: "not logged in on the host"}, "not logged in on the host"},
		{"unparseable address", port.Platform{Address: "://ghe.example", Credential: "cred-x"}, ""},
		{"address without scheme", port.Platform{Address: "ghe.example", Credential: "cred-x"}, ""},
		{"address with an empty host", port.Platform{Address: "file:///srv/git", Credential: "cred-x"}, ""},
		{"credential id with a slash", port.Platform{Address: "https://ghe.example", Credential: "cred/x"}, ""},
		{"credential id with a dot", port.Platform{Address: "https://ghe.example", Credential: "cred.x"}, ""},
		{"credential id with a space", port.Platform{Address: "https://ghe.example", Credential: "cred x"}, ""},
		{"credential id with a reference", port.Platform{Address: "https://ghe.example", Credential: "c${x}"}, ""},
	}
	for _, c := range leftOut {
		t.Run(c.name, func(t *testing.T) {
			b := mustBuild(t, planInputs{platforms: []port.Platform{c.p, good}, signing: "cred-sign"})
			if got, want := jsonOf(t, b.plan), jsonOf(t, alone.plan); got != want {
				t.Errorf("plan = %s\nwant the plan of the other platform alone: %s", got, want)
			}
			if !slices.Equal(b.platforms, alone.platforms) {
				t.Errorf("kept platforms = %+v, want %+v", b.platforms, alone.platforms)
			}
			if len(b.leftOut) != 1 || b.leftOut[0].address != c.p.Address || b.leftOut[0].reason == "" ||
				!strings.Contains(b.leftOut[0].reason, c.reason) {
				t.Errorf("left out = %+v, want %q with a reason containing %q", b.leftOut, c.p.Address, c.reason)
			}
		})
	}

	noWrapper := []struct {
		name     string
		cli, env string
	}{
		{"empty CLI", "", "GHE_TOKEN"},
		{"CLI with a slash", "bin/gh", "GHE_TOKEN"},
		{"token variable not a variable name", "gh", "GHE-TOKEN"},
		{"empty token variable", "gh", ""},
	}
	withWrapper := port.Platform{Address: "https://ghe.example", Credential: "cred-ghe", CLI: "gh", TokenEnv: "GHE_TOKEN"}
	full := mustBuild(t, planInputs{platforms: []port.Platform{good, withWrapper}, signing: "cred-sign"})
	for _, c := range noWrapper {
		t.Run(c.name, func(t *testing.T) {
			p := withWrapper
			p.CLI, p.TokenEnv = c.cli, c.env
			b := mustBuild(t, planInputs{platforms: []port.Platform{good, p}, signing: "cred-sign"})
			if got, want := withoutWrapperItem(t, b.plan), withoutWrapperItem(t, full.plan); got != want {
				t.Errorf("plan = %s\nwant the git route and plain helper kept: %s", got, want)
			}
			if helperAt(b.plan, scratch+"token/ghe.example/helper") == nil || !slices.Contains(routeHosts(b.plan), "ghe.example") {
				t.Errorf("the platform lost its git route or plain helper")
			}
			wantKept := []keptPlatform{
				{address: "https://ghe.example", helper: scratch + "token/ghe.example/helper"},
				{address: "https://github.com", helper: scratch + "token/github.com/helper", cli: "gh", tokenEnv: "GH_TOKEN"},
			}
			if !slices.Equal(b.platforms, wantKept) {
				t.Errorf("kept platforms = %+v, want %+v", b.platforms, wantKept)
			}
			if len(b.leftOut) != 0 {
				t.Errorf("left out = %+v, want none", b.leftOut)
			}
		})
	}

	t.Run("every platform left out", func(t *testing.T) {
		b := mustBuild(t, planInputs{platforms: []port.Platform{leftOut[0].p, leftOut[1].p}})
		if len(b.leftOut) != 2 || len(b.platforms) != 0 {
			t.Errorf("left out = %+v, kept = %+v; want both left out", b.leftOut, b.platforms)
		}
		wantItems(t, b.plan.Items, slices.Concat([]delivery.Item{{File: &delivery.FileTarget{Path: scratch + "known_hosts"}}, emptyWrapperItem()}, gitEnvItems()))
	})

	t.Run("signing credential id outside the set", func(t *testing.T) {
		for _, id := range []string{"cred/sign", "cred.sign", "c${x}"} {
			if _, err := buildPlan(planInputs{platforms: []port.Platform{good}, signing: id}); err == nil {
				t.Errorf("buildPlan with signing credential %q: nil error", id)
			}
		}
	})
}

// TestPlanEscapesDollar checks that literal text put into templates has every
// $ doubled while exec's own references stay unescaped.
func TestPlanEscapesDollar(t *testing.T) {
	in := fullInputs()
	in.knownHosts = []byte("h1 ssh-rsa AAA$B\n$$ ${x} $\n")
	b := mustBuild(t, in)
	var file string
	for _, it := range b.plan.Items {
		if it.File != nil && it.File.Path == scratch+"known_hosts" {
			file = it.Value
		}
	}
	if want := "h1 ssh-rsa AAA$$B\n$$$$ $${x} $$\n"; file != want {
		t.Errorf("known_hosts template = %q, want %q", file, want)
	}
	if sock, _ := envItem(b.plan, "SSH_AUTH_SOCK"); sock.Value != "${socket("+scratch+"ssh-sign)}" {
		t.Errorf("SSH_AUTH_SOCK template = %q", sock.Value)
	}
	loneDollar := func(s string) bool {
		for i := 0; i < len(s); i++ {
			if s[i] != '$' {
				continue
			}
			if i+1 >= len(s) || (s[i+1] != '$' && s[i+1] != '{') {
				return true
			}
			if s[i+1] == '$' {
				i++
			}
		}
		return false
	}
	for _, it := range b.plan.Items {
		texts := []string{it.Value}
		if it.Helper != nil {
			texts = nil
			for _, r := range it.Helper.Routes {
				texts = slices.AppendSeq(texts, maps.Values(r.Slots))
			}
		}
		for _, s := range texts {
			if loneDollar(s) {
				t.Errorf("template %q has a $ that starts nothing", s)
			}
		}
	}
}

// TestPlanWithoutSigning checks that without a signing credential the plan
// has no signing helper and no SSH_AUTH_SOCK but keeps the git variables.
func TestPlanWithoutSigning(t *testing.T) {
	check := func(t *testing.T, b builtPlan) {
		t.Helper()
		if helperAt(b.plan, scratch+"ssh-sign") != nil {
			t.Error("plan has the ssh-sign helper")
		}
		if _, ok := envItem(b.plan, "SSH_AUTH_SOCK"); ok {
			t.Error("plan sets SSH_AUTH_SOCK")
		}
		for alias := range b.plan.Use {
			if strings.HasPrefix(alias, "signing-") {
				t.Errorf("plan uses %s", alias)
			}
		}
		if len(b.signer) != 0 {
			t.Errorf("signer = %q, want empty", b.signer)
		}
		for _, want := range gitEnvItems() {
			if got, ok := envItem(b.plan, want.Env); !ok || got != want {
				t.Errorf("variable %s = %+v, want %+v", want.Env, got, want)
			}
		}
	}
	t.Run("platforms and named credentials", func(t *testing.T) {
		in := fullInputs()
		in.signing = ""
		check(t, mustBuild(t, in))
	})
	t.Run("nothing else", func(t *testing.T) {
		b := mustBuild(t, planInputs{})
		check(t, b)
		wantItems(t, b.plan.Items, slices.Concat([]delivery.Item{{File: &delivery.FileTarget{Path: scratch + "known_hosts"}}, emptyWrapperItem()}, gitEnvItems()))
	})
}

// TestPlanRecord checks the plan record's format, its decoding, and that it
// changes exactly when the plan changes.
func TestPlanRecord(t *testing.T) {
	base := mustBuild(t, fullInputs())

	t.Run("format", func(t *testing.T) {
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(base.encoded, &fields); err != nil {
			t.Fatalf("record is not a JSON object: %v", err)
		}
		if keys := slices.Sorted(maps.Keys(fields)); !slices.Equal(keys, []string{"aliases", "digest", "named", "version"}) {
			t.Errorf("record keys = %q", keys)
		}
		if string(fields["version"]) != "1" {
			t.Errorf("version = %s, want 1", fields["version"])
		}
		plan, err := json.Marshal(base.plan)
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(plan)
		if want := `"` + hex.EncodeToString(sum[:]) + `"`; string(fields["digest"]) != want {
			t.Errorf("digest = %s, want %s", fields["digest"], want)
		}
		var named, aliases map[string]string
		if json.Unmarshal(fields["named"], &named) != nil || !maps.Equal(named, base.record.Named) {
			t.Errorf("named = %s, want %v", fields["named"], base.record.Named)
		}
		if json.Unmarshal(fields["aliases"], &aliases) != nil || !maps.Equal(aliases, base.record.Aliases) {
			t.Errorf("aliases = %s, want %v", fields["aliases"], base.record.Aliases)
		}
		empty := mustBuild(t, planInputs{})
		if !bytes.Contains(empty.encoded, []byte(`"named":{}`)) {
			t.Errorf("record without named credentials = %s, want an empty named object", empty.encoded)
		}
	})

	t.Run("round trip", func(t *testing.T) {
		r, ok := decodeRecord(base.encoded)
		if !ok || !reflect.DeepEqual(r, base.record) {
			t.Errorf("decodeRecord = %+v, %v; want %+v", r, ok, base.record)
		}
		if !recordMatches(base.encoded, base) {
			t.Error("recordMatches(own record) = false")
		}
		if !namedMatch(base.encoded, map[string]string{"API_KEY": "cred-api", "NPM_TOKEN": "cred-npm"}) {
			t.Error("namedMatch(own names) = false")
		}
	})

	t.Run("no template text", func(t *testing.T) {
		for _, s := range []string{"${", "$$", scratch, "AAAAC3Nza", "ssh-ed25519"} {
			if bytes.Contains(base.encoded, []byte(s)) {
				t.Errorf("record %s holds %q", base.encoded, s)
			}
		}
	})

	t.Run("changes with the plan", func(t *testing.T) {
		variants := map[string]func(*planInputs){
			"known_hosts":         func(in *planInputs) { in.knownHosts = []byte("github.com ssh-ed25519 BBBB\n") },
			"platform credential": func(in *planInputs) { in.platforms[0].Credential = "cred-gh2" },
			"platform address":    func(in *planInputs) { in.platforms[0].Address = "https://github.example" },
			"platform added": func(in *planInputs) {
				in.platforms = append(in.platforms, port.Platform{Address: "https://gitlab.example", Credential: "cred-gl"})
			},
			"platform removed":      func(in *planInputs) { in.platforms = in.platforms[:1] },
			"signing credential":    func(in *planInputs) { in.signing = "cred-sign2" },
			"no signing credential": func(in *planInputs) { in.signing = "" },
			"named credential":      func(in *planInputs) { in.named["API_KEY"] = "cred-api2" },
			"named added":           func(in *planInputs) { in.named["EXTRA"] = "cred-extra" },
			"no named":              func(in *planInputs) { in.named = nil },
		}
		for name, change := range variants {
			in := fullInputs()
			change(&in)
			b := mustBuild(t, in)
			if b.record.Digest == base.record.Digest {
				t.Errorf("%s: digest unchanged", name)
			}
			if recordMatches(base.encoded, b) {
				t.Errorf("%s: recordMatches = true", name)
			}
		}
	})

	t.Run("not a record", func(t *testing.T) {
		other, err := json.Marshal(planRecord{Version: 2, Named: base.record.Named, Aliases: base.record.Aliases, Digest: base.record.Digest})
		if err != nil {
			t.Fatal(err)
		}
		for _, b := range [][]byte{nil, {}, []byte("not json"), []byte("null"), []byte(`{"version":1}`), other} {
			if _, ok := decodeRecord(b); ok {
				t.Errorf("decodeRecord(%q) ok", b)
			}
			if recordMatches(b, base) {
				t.Errorf("recordMatches(%q) = true", b)
			}
			if namedMatch(b, nil) {
				t.Errorf("namedMatch(%q, nil) = true", b)
			}
		}
	})

	t.Run("named map", func(t *testing.T) {
		in := fullInputs()
		in.named = map[string]string{"A": "cred-1"}
		withA := mustBuild(t, in).encoded
		cases := []struct {
			named map[string]string
			want  bool
		}{
			{map[string]string{"A": "cred-1"}, true},
			{map[string]string{"A": "cred-2"}, false},
			{map[string]string{"B": "cred-1"}, false},
			{map[string]string{"A": "cred-1", "B": "cred-2"}, false},
			{map[string]string{}, false},
			{nil, false},
		}
		for _, c := range cases {
			if got := namedMatch(withA, c.named); got != c.want {
				t.Errorf("namedMatch(record naming A, %v) = %v, want %v", c.named, got, c.want)
			}
		}
		in.named = nil
		none := mustBuild(t, in).encoded
		if !namedMatch(none, nil) || !namedMatch(none, map[string]string{}) {
			t.Error("a record without named credentials does not match no names")
		}
		if namedMatch(none, map[string]string{"A": "cred-1"}) {
			t.Error("a record without named credentials matches A")
		}
	})
}

// TestPlanDeterministic checks that the same inputs, in any platform order
// and map iteration order, give byte-identical plans and records.
func TestPlanDeterministic(t *testing.T) {
	first := mustBuild(t, fullInputs())
	firstPlan := jsonOf(t, first.plan)
	for i := range 20 {
		in := fullInputs()
		if i%2 == 1 {
			slices.Reverse(in.platforms)
		}
		in.named = maps.Clone(in.named)
		b := mustBuild(t, in)
		if got := jsonOf(t, b.plan); got != firstPlan {
			t.Fatalf("build %d: plan = %s\nwant %s", i, got, firstPlan)
		}
		if !bytes.Equal(b.encoded, first.encoded) {
			t.Fatalf("build %d: record = %s\nwant %s", i, b.encoded, first.encoded)
		}
		if !slices.Equal(b.platforms, first.platforms) {
			t.Fatalf("build %d: kept platforms = %+v, want %+v", i, b.platforms, first.platforms)
		}
	}
}

func TestPlanRefusesDuplicateHosts(t *testing.T) {
	cases := []struct {
		name string
		a, b string
		host string
	}{
		{"case and trailing slash", "https://github.com", "https://GitHub.com/", "github.com"},
		{"two schemes", "https://ghe.example:8443", "http://ghe.example:8443", "ghe.example:8443"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := buildPlan(planInputs{platforms: []port.Platform{
				{Address: c.a, Credential: "cred-a"},
				{Address: c.b, Credential: "cred-b"},
			}})
			if !errors.Is(err, delivery.ErrInvalidPlan) {
				t.Fatalf("buildPlan error = %v, want one wrapping delivery.ErrInvalidPlan", err)
			}
			if !strings.Contains(err.Error(), c.host) {
				t.Errorf("error %q does not name the host %q", err, c.host)
			}
		})
	}

	t.Run("same host with a platform left out", func(t *testing.T) {
		mustBuild(t, planInputs{platforms: []port.Platform{
			{Address: "https://github.com", Credential: "cred-a"},
			{Address: "https://GitHub.com", Unavailable: "not logged in"},
		}})
	})
}
