package cred

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strings"

	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/credential/delivery"

	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/cliwrap"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
)

const (
	deliveryDir       = "/.speed-scratch/deepflow/"
	gitCredentialPath = deliveryDir + "git-credential"
	tokenHelperDir    = deliveryDir + "token/"
	tokenHelperFile   = "/helper"
	signerPath        = deliveryDir + "ssh-sign"
	signerSocket      = deliveryDir + "ssh.sock"
	knownHostsPath    = deliveryDir + "known_hosts"

	protocolGitCredential = "git-credential" //nolint:gosec // G101: the name of a helper protocol, not a credential
	protocolPlain         = "plain"
	protocolSSHAgent      = "ssh-agent"

	slotUsername = "username"
	slotPassword = "password"
	slotValue    = "value"
	slotKey      = "key"

	fieldUsername = "username"
	fieldPassword = "password"
	fieldKey      = "key"

	aliasTokenPrefix   = "token-"
	aliasSigningPrefix = "signing-"
	aliasNamedPrefix   = "named-"

	envGitConfigPrefix = "GIT_CONFIG_"
	envGitSSHCommand   = "GIT_SSH_COMMAND"
	envSSHAuthSock     = "SSH_AUTH_SOCK"

	recordVersion = 1
)

// ownVariables returns the names and prefixes of the variables the plan sets
// in every command.
func ownVariables() (names, prefixes []string) {
	return []string{envSSHAuthSock, envGitSSHCommand}, []string{envGitConfigPrefix}
}

// planInputs are what a sandbox's delivery plan is built from.
type planInputs struct {
	platforms []port.Platform
	// signing is the signing credential's ID; empty when no SSH agent is declared.
	signing    string
	knownHosts []byte
	// named maps each named credential's name to its credential ID.
	named map[string]string
}

// builtPlan is a delivery plan and what exec keeps and reports about it.
type builtPlan struct {
	plan delivery.Plan
	// signer is the signing helper's argv; empty without a signing credential.
	signer []string
	record planRecord
	// encoded is record as Records.SetPlan stores it.
	encoded []byte
	// platforms are the platforms whose tokens the plan delivers, in address order.
	platforms []keptPlatform
	leftOut   []leftOutPlatform
}

type keptPlatform struct {
	address string
	// helper is the path of the platform's plain helper.
	helper string
	// cli and tokenEnv are empty when the platform has no wrapper entry.
	cli, tokenEnv string
}

// leftOutPlatform is a platform whose token the plan does not deliver, with
// the reason for the log. wrapperOnly is set when the platform's token is
// still delivered and only its entry in the CLI wrapper's configuration is
// left out.
type leftOutPlatform struct {
	address, reason string
	wrapperOnly     bool
}

// planRecord is the summary of an applied plan in exec's sandbox record. It
// holds names, aliases and credential IDs, never a template or a value.
type planRecord struct {
	Version int               `json:"version"`
	Named   map[string]string `json:"named"`
	Aliases map[string]string `json:"aliases"`
	// Digest is the lowercase hex SHA-256 of the JSON encoding of the plan.
	Digest string `json:"digest"`
}

// buildPlan builds the delivery plan of in without I/O; the same inputs give
// byte-identical plans and records. A platform that cannot be delivered is
// left out and reported, never an error; a signing credential ID that cannot
// form an alias is an error.
//
// The platforms' host names are unique, compared without case and without
// scheme (the port counts); platform configuration validation refuses
// duplicates. Two delivered platforms with the same host name are an error
// wrapping delivery.ErrInvalidPlan that names the host, never one silently
// dropped.
func buildPlan(in planInputs) (builtPlan, error) {
	if in.signing != "" && !aliasSafe(in.signing) {
		return builtPlan{}, fmt.Errorf("the signing credential ID %q cannot form an alias", in.signing)
	}
	var b builtPlan
	use := map[string]credential.Use{}
	var routes []delivery.Route
	var helpers []delivery.Item
	seen := map[string]string{}
	platforms := slices.Clone(in.platforms)
	slices.SortStableFunc(platforms, func(x, y port.Platform) int { return cmp.Compare(x.Address, y.Address) })
	for _, p := range platforms {
		host, reason := platformHost(p)
		if reason != "" {
			b.leftOut = append(b.leftOut, leftOutPlatform{address: p.Address, reason: reason})
			continue
		}
		if first, dup := seen[host]; dup {
			return builtPlan{}, fmt.Errorf("%w: the platforms %q and %q have the same host name %q",
				delivery.ErrInvalidPlan, first, p.Address, host)
		}
		seen[host] = p.Address
		alias := aliasTokenPrefix + p.Credential
		use[alias] = credential.Use{Credential: p.Credential}
		routes = append(routes, delivery.Route{Host: host, Slots: map[string]string{
			slotUsername: reference(alias, fieldUsername),
			slotPassword: reference(alias, fieldPassword),
		}})
		helper := tokenHelperDir + host + tokenHelperFile
		helpers = append(helpers, delivery.Item{Helper: &delivery.HelperTarget{
			Path: helper, Protocol: protocolPlain,
			Routes: []delivery.Route{{Slots: map[string]string{slotValue: reference(alias, fieldPassword)}}},
		}})
		kept := keptPlatform{address: p.Address, helper: helper}
		if p.CLI != "" && !strings.Contains(p.CLI, "/") && exec.CheckVariableName(p.TokenEnv) == nil {
			kept.cli, kept.tokenEnv = p.CLI, p.TokenEnv
		}
		b.platforms = append(b.platforms, kept)
	}

	wrapper, wrapperLeftOut := wrapperConfig(b.platforms)
	b.leftOut = append(b.leftOut, wrapperLeftOut...)
	wrapperText, err := wrapperConfigText(wrapper)
	if err != nil {
		return builtPlan{}, err
	}

	var items []delivery.Item
	if len(routes) > 0 {
		items = append(items, delivery.Item{Helper: &delivery.HelperTarget{
			Path: gitCredentialPath, Protocol: protocolGitCredential, Routes: routes,
		}})
	}
	items = append(items, helpers...)
	if in.signing != "" {
		signingAlias := aliasSigningPrefix + in.signing
		use[signingAlias] = credential.Use{Credential: in.signing}
		items = append(items, delivery.Item{Helper: &delivery.HelperTarget{
			Path: signerPath, Protocol: protocolSSHAgent, Socket: signerSocket,
			Routes: []delivery.Route{{Slots: map[string]string{slotKey: reference(signingAlias, fieldKey)}}},
		}})
		b.signer = []string{signerPath, "serve"}
	}
	items = append(items,
		delivery.Item{File: &delivery.FileTarget{Path: knownHostsPath}, Value: literal(string(in.knownHosts))},
		delivery.Item{File: &delivery.FileTarget{Path: cliwrap.ConfigPath}, Value: wrapperText},
		delivery.Item{Env: envGitConfigPrefix + "COUNT", Value: "2"},
		delivery.Item{Env: envGitConfigPrefix + "KEY_0", Value: "credential.helper"},
		delivery.Item{Env: envGitConfigPrefix + "VALUE_0", Value: ""},
		delivery.Item{Env: envGitConfigPrefix + "KEY_1", Value: "credential.helper"},
		delivery.Item{Env: envGitConfigPrefix + "VALUE_1", Value: literal(gitCredentialPath)},
		delivery.Item{Env: envGitSSHCommand, Value: literal(exec.ProgramBinDir + "/ssh -o UserKnownHostsFile=" + knownHostsPath +
			" -o StrictHostKeyChecking=yes -o BatchMode=yes")},
	)
	if in.signing != "" {
		items = append(items, delivery.Item{Env: envSSHAuthSock, Value: "${socket(" + literal(signerPath) + ")}"})
	}
	for _, name := range slices.Sorted(maps.Keys(in.named)) {
		alias := aliasNamedPrefix + name
		use[alias] = credential.Use{Credential: in.named[name]}
		items = append(items, delivery.Item{Env: name, Value: reference(alias, ValueField)})
	}
	b.plan = delivery.Plan{Use: use, Items: items}

	encoded, err := json.Marshal(b.plan)
	if err != nil {
		return builtPlan{}, fmt.Errorf("encode the delivery plan: %w", err)
	}
	sum := sha256.Sum256(encoded)
	aliases := make(map[string]string, len(use))
	for alias, u := range use {
		aliases[alias] = u.Credential
	}
	named := maps.Clone(in.named)
	if named == nil {
		named = map[string]string{}
	}
	b.record = planRecord{Version: recordVersion, Named: named, Aliases: aliases, Digest: hex.EncodeToString(sum[:])}
	if b.encoded, err = json.Marshal(b.record); err != nil {
		return builtPlan{}, fmt.Errorf("encode the plan record: %w", err)
	}
	return b, nil
}

// platformHost returns the route host of p, or why p's token cannot be
// delivered.
func platformHost(p port.Platform) (host, reason string) {
	if p.Credential == "" {
		if p.Unavailable == "" {
			return "", "no token credential"
		}
		return "", "no token credential: " + p.Unavailable
	}
	u, err := url.Parse(p.Address)
	if err != nil || u.Host == "" {
		return "", "the address has no host"
	}
	if !aliasSafe(p.Credential) {
		return "", fmt.Sprintf("the token credential ID %q cannot form an alias", p.Credential)
	}
	return strings.ToLower(u.Host), ""
}

func aliasSafe(id string) bool {
	return id != "" && !strings.ContainsFunc(id, func(r rune) bool {
		return (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '_' && r != '-'
	})
}

// literal returns template text that renders as s.
func literal(s string) string { return strings.ReplaceAll(s, "$", "$$") }

func reference(alias, field string) string { return "${" + alias + "." + field + "}" }

// decodeRecord returns the plan record stored as b; ok is false when b is
// empty, is not a plan record or has another version.
func decodeRecord(b []byte) (r planRecord, ok bool) {
	if len(b) == 0 || json.Unmarshal(b, &r) != nil {
		return planRecord{}, false
	}
	if r.Version != recordVersion || len(r.Digest) != 2*sha256.Size {
		return planRecord{}, false
	}
	return r, true
}

// recordMatches reports whether recorded is the record of b.
func recordMatches(recorded []byte, b builtPlan) bool {
	r, ok := decodeRecord(recorded)
	return ok && r.Version == b.record.Version && r.Digest == b.record.Digest &&
		maps.Equal(r.Named, b.record.Named) && maps.Equal(r.Aliases, b.record.Aliases)
}

// namedMatch reports whether recorded names exactly the named credentials in
// named; no names and an empty map are the same.
func namedMatch(recorded []byte, named map[string]string) bool {
	r, ok := decodeRecord(recorded)
	return ok && maps.Equal(r.Named, named)
}
