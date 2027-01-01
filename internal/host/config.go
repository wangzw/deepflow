package host

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/moby/moby/client"
	"github.com/vislake/speed/pkg/config"
	configyaml "github.com/vislake/speed/pkg/config/format/yaml"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/sandbox"
)

// Config is the service configuration read from one YAML file. Every path in
// it is absolute and cleaned. Each field's comment names the key it comes
// from and its default; a key without a default is required.
type Config struct {
	// File is the absolute path of the file LoadConfig read; DecodeConfig
	// leaves it empty.
	File  string
	Paths PathsConfig
	// MountSources are the directories sandboxes may mount, sorted by name.
	MountSources []MountSource
	Network      NetworkConfig
	Sandbox      SandboxConfig
	Sessions     SessionsConfig
	Telemetry    TelemetryConfig
	Database     DatabaseConfig
	Log          LogConfig
}

// PathsConfig holds the directories and files of the host.
type PathsConfig struct {
	DataDir    string // paths.data-dir
	ProgramDir string // paths.program-dir
	// ProjectRoots maps each project root's name to its directory
	// (paths.project-roots.<name>); it has at least one entry.
	ProjectRoots      map[string]string
	ServiceDir        string    // paths.service-dir
	MemoryRoot        string    // paths.memory-root
	ClaudeConfigDir   string    // paths.claude-config-dir, default <home>/.claude
	CredentialsDir    string    // paths.credentials-dir
	KnownHosts        string    // paths.known-hosts, default <home>/.ssh/known_hosts
	SSHAgent          *SSHAgent // paths.ssh-agent, nil when not given
	EncryptionKeyFile string    // paths.encryption-key-file, default <data-dir>/encryption.key
}

// SSHAgent is an SSH agent the host offers to sandboxes.
type SSHAgent struct {
	Name   string // paths.ssh-agent.name
	Socket string // paths.ssh-agent.socket
}

// NetworkConfig holds the listener settings.
type NetworkConfig struct {
	ListenAddress        netip.AddrPort // network.listen-address, the sessions' listener
	BrowserListenAddress netip.AddrPort // network.browser-listen-address, a loopback address, default 127.0.0.1:7401
	SandboxAddress       netip.AddrPort // network.sandbox-address
	SandboxNetwork       string         // network.sandbox-network, default speed-sandbox
	DrainTimeout         time.Duration  // network.drain-timeout, default 30s
	WriteTimeout         time.Duration  // network.write-timeout, default 30s
}

// SandboxConfig holds the sandbox settings.
type SandboxConfig struct {
	DefaultImage  string   // sandbox.default-image
	AllowedImages []string // sandbox.allowed-images, default ["*"]
	Deployment    string   // sandbox.deployment
	// Supervisors maps amd64 or arm64 to the supervisor program
	// (sandbox.supervisors), default {<GOARCH>: <program-dir>/supervisor}.
	Supervisors map[string]string
	// Helpers maps amd64 or arm64 to the credential helper program
	// (sandbox.helpers), default {<GOARCH>: <program-dir>/credential-helper}.
	Helpers           map[string]string
	HelperRetry       time.Duration // sandbox.helper-retry, default 5m
	DockerHost        string        // sandbox.docker-host, default empty for the local Docker socket
	ReconcileInterval time.Duration // sandbox.reconcile-interval, default 1m
	MaxSandboxes      int           // sandbox.max-sandboxes, default 0 for no limit
}

// SessionsConfig holds the settings of session checks.
type SessionsConfig struct {
	CheckInterval               time.Duration // sessions.check-interval, default 1m
	LeftoverSandboxGrace        time.Duration // sessions.leftover-sandbox-grace, default 10m
	AssistantSilentFor          time.Duration // sessions.assistant-silent-for, default 30m
	AssistantStopGrace          time.Duration // sessions.assistant-stop-grace, default 5m
	AssistantInvalidResultLimit int           // sessions.assistant-invalid-result-limit, default 3
	TranscriptRetentionDays     int           // sessions.transcript-retention-days, default 365
}

// TelemetryConfig holds the telemetry settings.
type TelemetryConfig struct {
	RawEventRetention time.Duration // telemetry.raw-event-retention, default 2160h
	CommandTextLimit  int           // telemetry.command-text-limit in bytes, default 16384
	QueueLimit        int           // telemetry.queue-limit in events, default 10000
	RequestSizeLimit  int64         // telemetry.request-size-limit in bytes, default 4194304
}

// DatabaseConfig holds the database settings.
type DatabaseConfig struct {
	// SlowStatementThreshold is database.slow-statement-threshold, default
	// 200ms: a statement running longer is logged as a warning; 0s logs none.
	SlowStatementThreshold time.Duration
}

// LogConfig holds the service log settings.
type LogConfig struct {
	Level     string // log.level, default info
	MaxSizeMB int    // log.max-size-mb, default 100
	MaxFiles  int    // log.max-files, default 10
}

// LoadConfig reads the configuration file at path, decodes and validates it
// and checks the host against it. Every problem found is returned in one *ConfigError; a file that cannot
// be read is a *ConfigError with one problem wrapping the cause, so
// errors.Is(err, fs.ErrNotExist) holds for a missing file. Settings come only
// from the file: no environment variable is read, except that HOME gives the
// defaults of paths.claude-config-dir and paths.known-hosts. LoadConfig writes
// nothing.
func LoadConfig(ctx context.Context, path string) (Config, error) {
	file, err := filepath.Abs(path)
	if err != nil {
		return Config{}, newConfigError(path, []ConfigProblem{fileProblem(err)})
	}
	data, err := readConfigFile(file)
	if err != nil {
		return Config{}, newConfigError(file, []ConfigProblem{fileProblem(err)})
	}
	cfg, problems, bad := decodeConfig(ctx, data)
	problems = append(problems, runHostChecks(&cfg, bad)...)
	if len(problems) > 0 {
		return Config{}, newConfigError(file, problems)
	}
	cfg.File = file
	return cfg, nil
}

// DecodeConfig decodes and validates a configuration document as LoadConfig
// does after reading the file, and returns its problems in one *ConfigError
// whose File is empty.
func DecodeConfig(ctx context.Context, data []byte) (Config, error) {
	cfg, problems, _ := decodeConfig(ctx, data)
	if len(problems) > 0 {
		return Config{}, newConfigError("", problems)
	}
	return cfg, nil
}

// readConfigFile resolves symbolic links in file, then reads the file it names
// through a root opened on its directory.
func readConfigFile(file string) ([]byte, error) {
	resolved, err := filepath.EvalSymlinks(file)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(filepath.Dir(resolved))
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	return root.ReadFile(filepath.Base(resolved))
}

func fileProblem(err error) ConfigProblem {
	return ConfigProblem{Requirement: "a readable file: " + err.Error(), cause: err}
}

const (
	keyDataDir                     = "paths.data-dir"
	keyProgramDir                  = "paths.program-dir"
	keyProjectRoots                = "paths.project-roots"
	keyServiceDir                  = "paths.service-dir"
	keyMemoryRoot                  = "paths.memory-root"
	keyClaudeConfigDir             = "paths.claude-config-dir"
	keyCredentialsDir              = "paths.credentials-dir" //nolint:gosec // G101: a configuration key name, not a credential.
	keyKnownHosts                  = "paths.known-hosts"
	keySSHAgentName                = "paths.ssh-agent.name"
	keySSHAgentSocket              = "paths.ssh-agent.socket"
	keyEncryptionKeyFile           = "paths.encryption-key-file"
	keyListenAddress               = "network.listen-address"
	keyBrowserListenAddress        = "network.browser-listen-address"
	keySandboxAddress              = "network.sandbox-address"
	keySandboxNetwork              = "network.sandbox-network"
	keyDrainTimeout                = "network.drain-timeout"
	keyWriteTimeout                = "network.write-timeout"
	keyDefaultImage                = "sandbox.default-image"
	keyAllowedImages               = "sandbox.allowed-images"
	keyDeployment                  = "sandbox.deployment"
	keySupervisors                 = "sandbox.supervisors"
	keyHelpers                     = "sandbox.helpers"
	keyHelperRetry                 = "sandbox.helper-retry"
	keyDockerHost                  = "sandbox.docker-host"
	keyReconcileInterval           = "sandbox.reconcile-interval"
	keyMaxSandboxes                = "sandbox.max-sandboxes"
	keyCheckInterval               = "sessions.check-interval"
	keyLeftoverSandboxGrace        = "sessions.leftover-sandbox-grace"
	keyAssistantSilentFor          = "sessions.assistant-silent-for"
	keyAssistantStopGrace          = "sessions.assistant-stop-grace"
	keyAssistantInvalidResultLimit = "sessions.assistant-invalid-result-limit"
	keyTranscriptRetentionDays     = "sessions.transcript-retention-days"
	keyRawEventRetention           = "telemetry.raw-event-retention"
	keyCommandTextLimit            = "telemetry.command-text-limit"
	keyQueueLimit                  = "telemetry.queue-limit"
	keyRequestSizeLimit            = "telemetry.request-size-limit"
	keySlowStatementThreshold      = "database.slow-statement-threshold"
	keyLogLevel                    = "log.level"
	keyLogMaxSizeMB                = "log.max-size-mb"
	keyLogMaxFiles                 = "log.max-files"
)

const (
	defaultBrowserListenAddress = "127.0.0.1:7401"
	defaultSandboxNetwork       = "speed-sandbox"
	defaultDrainTimeout         = 30 * time.Second
	defaultWriteTimeout         = 30 * time.Second
	defaultAllowedImage         = "*"
	defaultHelperRetry          = 5 * time.Minute
	defaultReconcileInterval    = time.Minute
	defaultCheckInterval        = time.Minute
	defaultLeftoverSandboxGrace = 10 * time.Minute
	defaultAssistantSilentFor   = 30 * time.Minute
	defaultAssistantStopGrace   = 5 * time.Minute
	defaultInvalidResultLimit   = 3
	defaultTranscriptRetention  = 365
	defaultRawEventRetention    = 2160 * time.Hour
	defaultCommandTextLimit     = 16384
	defaultQueueLimit           = 10000
	defaultRequestSizeLimit     = 4194304
	defaultSlowStatement        = 200 * time.Millisecond
	defaultLogLevel             = "info"
	defaultLogMaxSizeMB         = 100
	defaultLogMaxFiles          = 10

	encryptionKeyFileName    = "encryption.key"
	supervisorFileName       = "supervisor"
	credentialHelperFileName = "credential-helper" //nolint:gosec // G101: a program file name, not a credential.

	minDrainTimeout      = 5 * time.Second
	maxHelperRetry       = 30 * time.Minute
	minReconcileInterval = time.Second
)

const (
	requireAbsolutePath     = "an absolute path"
	requireNoQuestionMark   = "an absolute path without '?' (it would break the database locator)"
	requireHomeDirectory    = "an absolute path; the default lies in the home directory, which is not known"
	requireProjectRootName  = "a name of 1 to 32 lowercase letters, digits and hyphens, starting with a letter or a digit"
	requireSSHAgentName     = "lowercase letters, digits and hyphens, starting with a letter or a digit"
	requireSSHAgentSocket   = "given together with " + keySSHAgentName
	requireSSHAgentWithName = "given together with " + keySSHAgentSocket
	requireAddress          = "an IP address and a port, such as 172.30.0.1:7400"
	requirePort             = "a port from 1 to 65535"
	requireSpecified        = "not an unspecified address (0.0.0.0 or ::)"
	requireNotLoopback      = "not a loopback address"
	requireBrowserAddress   = "a loopback IP address (127.0.0.0/8 or ::1) and a port from 1 to 65535, such as " + defaultBrowserListenAddress + ", not the same as " + keyListenAddress
	requireSandboxNetwork   = "letters, digits, underscores, dots and hyphens, starting with a letter or a digit"
	requireDrainTimeout     = "more than 5s"
	requireNotEmpty         = "not empty"
	requireDeployment       = "1 to 32 lowercase letters, digits and hyphens"
	requireArchitecture     = "an architecture of amd64 or arm64"
	requireDockerHost       = "empty, or a Docker daemon address such as unix:///var/run/docker.sock or tcp://10.0.0.5:2376"
	requireUnknownKey       = "not a configuration key"
	requireSection          = "a section: a mapping of the keys under it"
)

var (
	projectRootNamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,31}$`)
	sshAgentNamePattern    = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*$`)
	sandboxNetworkPattern  = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]*$`)
	deploymentPattern      = regexp.MustCompile(`^[a-z0-9-]{1,32}$`)
)

type configCarrier struct {
	Paths     pathsCarrier     `config:"paths"`
	Network   networkCarrier   `config:"network"`
	Sandbox   sandboxCarrier   `config:"sandbox"`
	Sessions  sessionsCarrier  `config:"sessions"`
	Telemetry telemetryCarrier `config:"telemetry"`
	Database  databaseCarrier  `config:"database"`
	Log       logCarrier       `config:"log"`
}

type pathsCarrier struct {
	DataDir           string            `config:"data-dir"`
	ProgramDir        string            `config:"program-dir"`
	ProjectRoots      map[string]string `config:"project-roots"`
	ServiceDir        string            `config:"service-dir"`
	MemoryRoot        string            `config:"memory-root"`
	ClaudeConfigDir   string            `config:"claude-config-dir"`
	CredentialsDir    string            `config:"credentials-dir"`
	KnownHosts        string            `config:"known-hosts"`
	SSHAgent          sshAgentCarrier   `config:"ssh-agent"`
	EncryptionKeyFile string            `config:"encryption-key-file"`
}

type sshAgentCarrier struct {
	Name   string `config:"name"`
	Socket string `config:"socket"`
}

type networkCarrier struct {
	ListenAddress        string        `config:"listen-address"`
	BrowserListenAddress string        `config:"browser-listen-address"`
	SandboxAddress       string        `config:"sandbox-address"`
	SandboxNetwork       string        `config:"sandbox-network"`
	DrainTimeout         time.Duration `config:"drain-timeout"`
	WriteTimeout         time.Duration `config:"write-timeout"`
}

type sandboxCarrier struct {
	DefaultImage      string            `config:"default-image"`
	AllowedImages     []string          `config:"allowed-images"`
	Deployment        string            `config:"deployment"`
	Supervisors       map[string]string `config:"supervisors"`
	Helpers           map[string]string `config:"helpers"`
	HelperRetry       time.Duration     `config:"helper-retry"`
	DockerHost        string            `config:"docker-host"`
	ReconcileInterval time.Duration     `config:"reconcile-interval"`
	MaxSandboxes      int               `config:"max-sandboxes"`
}

type sessionsCarrier struct {
	CheckInterval               time.Duration `config:"check-interval"`
	LeftoverSandboxGrace        time.Duration `config:"leftover-sandbox-grace"`
	AssistantSilentFor          time.Duration `config:"assistant-silent-for"`
	AssistantStopGrace          time.Duration `config:"assistant-stop-grace"`
	AssistantInvalidResultLimit int           `config:"assistant-invalid-result-limit"`
	TranscriptRetentionDays     int           `config:"transcript-retention-days"`
}

type telemetryCarrier struct {
	RawEventRetention time.Duration `config:"raw-event-retention"`
	CommandTextLimit  int           `config:"command-text-limit"`
	QueueLimit        int           `config:"queue-limit"`
	RequestSizeLimit  int64         `config:"request-size-limit"`
}

type databaseCarrier struct {
	SlowStatementThreshold time.Duration `config:"slow-statement-threshold"`
}

type logCarrier struct {
	Level     string `config:"level"`
	MaxSizeMB int    `config:"max-size-mb"`
	MaxFiles  int    `config:"max-files"`
}

func defaultCarrier() configCarrier {
	var c configCarrier
	c.Network.BrowserListenAddress = defaultBrowserListenAddress
	c.Network.SandboxNetwork = defaultSandboxNetwork
	c.Network.DrainTimeout = defaultDrainTimeout
	c.Network.WriteTimeout = defaultWriteTimeout
	c.Sandbox.AllowedImages = []string{defaultAllowedImage}
	c.Sandbox.HelperRetry = defaultHelperRetry
	c.Sandbox.ReconcileInterval = defaultReconcileInterval
	c.Sessions.CheckInterval = defaultCheckInterval
	c.Sessions.LeftoverSandboxGrace = defaultLeftoverSandboxGrace
	c.Sessions.AssistantSilentFor = defaultAssistantSilentFor
	c.Sessions.AssistantStopGrace = defaultAssistantStopGrace
	c.Sessions.AssistantInvalidResultLimit = defaultInvalidResultLimit
	c.Sessions.TranscriptRetentionDays = defaultTranscriptRetention
	c.Telemetry.RawEventRetention = defaultRawEventRetention
	c.Telemetry.CommandTextLimit = defaultCommandTextLimit
	c.Telemetry.QueueLimit = defaultQueueLimit
	c.Telemetry.RequestSizeLimit = defaultRequestSizeLimit
	c.Database.SlowStatementThreshold = defaultSlowStatement
	c.Log.Level = defaultLogLevel
	c.Log.MaxSizeMB = defaultLogMaxSizeMB
	c.Log.MaxFiles = defaultLogMaxFiles
	return c
}

func configItems() map[string]config.Item {
	required := func(constraints ...config.Constraint) config.Item {
		return config.Item{Origins: config.OriginPrimary, Required: true, Constraints: constraints}
	}
	optional := func(constraints ...config.Constraint) config.Item {
		return config.Item{Origins: config.OriginPrimary, Constraints: constraints}
	}
	atLeast := func(bound float64) config.Constraint { return config.Range(bound, math.Inf(1)) }
	return map[string]config.Item{
		keyDataDir:                     required(),
		keyProgramDir:                  required(),
		keyProjectRoots:                required(config.NonEmpty()),
		keyServiceDir:                  required(),
		keyMemoryRoot:                  required(),
		keyClaudeConfigDir:             optional(),
		keyCredentialsDir:              required(),
		keyKnownHosts:                  optional(),
		keySSHAgentName:                optional(),
		keySSHAgentSocket:              optional(),
		keyEncryptionKeyFile:           optional(),
		keyListenAddress:               required(),
		keyBrowserListenAddress:        optional(),
		keySandboxAddress:              required(),
		keySandboxNetwork:              optional(),
		keyDrainTimeout:                optional(),
		keyWriteTimeout:                optional(config.Positive()),
		keyDefaultImage:                required(config.NonEmpty()),
		keyAllowedImages:               optional(config.NonEmpty()),
		keyDeployment:                  required(),
		keySupervisors:                 optional(),
		keyHelpers:                     optional(),
		keyHelperRetry:                 optional(config.Range(0, float64(maxHelperRetry))),
		keyDockerHost:                  optional(),
		keyReconcileInterval:           optional(atLeast(float64(minReconcileInterval))),
		keyMaxSandboxes:                optional(atLeast(0)),
		keyCheckInterval:               optional(config.Positive()),
		keyLeftoverSandboxGrace:        optional(config.Positive()),
		keyAssistantSilentFor:          optional(config.Positive()),
		keyAssistantStopGrace:          optional(config.Positive()),
		keyAssistantInvalidResultLimit: optional(atLeast(1)),
		keyTranscriptRetentionDays:     optional(atLeast(1)),
		keyRawEventRetention:           optional(config.Positive()),
		keyCommandTextLimit:            optional(atLeast(1)),
		keyQueueLimit:                  optional(atLeast(1)),
		keyRequestSizeLimit:            optional(atLeast(1)),
		keySlowStatementThreshold:      optional(atLeast(0)),
		keyLogLevel:                    optional(config.OneOf("debug", "info", "warn", "error")),
		keyLogMaxSizeMB:                optional(atLeast(1)),
		keyLogMaxFiles:                 optional(atLeast(1)),
	}
}

func configSchema() config.Schema {
	prototype := defaultCarrier()
	return config.Schema{
		Mounts: []config.Mount{{Value: &prototype}},
		Items:  configItems(),
	}
}

const (
	documentScheme  = "deepflow-config"
	documentLocator = documentScheme + ":document"
)

// documentSource serves the configuration document from memory, so the
// registry that loads it needs no file transport.
type documentSource struct{ data []byte }

func (documentSource) Scheme() string { return documentScheme }

func (s documentSource) Fetch(context.Context, *url.URL) ([]byte, string, error) {
	return s.data, "yaml", nil
}

// loadDocument loads data over a registry of its own. It registers no
// config.HostIdentity, so no environment variable name is derived, and every
// item reads only the primary source.
func loadDocument(ctx context.Context, data []byte) (config.Reader, error) {
	reg := core.New()
	reg.Register(config.Module())
	reg.Register(configyaml.Module())
	reg.Register(core.Module{Name: "host", Resources: []any{configSchema()}})
	reg.Register(core.Module{Name: "host-config-document", Resources: []any{config.Source(documentSource{data: data})}})
	return config.LoadWith(ctx, reg, []string{"--config", documentLocator}, config.LoadOptions{Stderr: io.Discard})
}

func parseDocument(data []byte) (map[string]any, error) {
	for _, res := range configyaml.Module().Resources {
		if format, ok := res.(config.Format); ok {
			return format.Unmarshal(data)
		}
	}
	return nil, errors.New("the speed YAML module delivers no config.Format")
}

// decodeConfig decodes the document and returns the problems of its values and
// the keys that have one.
func decodeConfig(ctx context.Context, data []byte) (Config, []ConfigProblem, map[string]bool) {
	tree, err := parseDocument(data)
	if err != nil {
		return Config{}, []ConfigProblem{{Requirement: "valid YAML: " + err.Error(), cause: err}}, nil
	}
	reader, err := loadDocument(ctx, data)
	if err != nil {
		return Config{}, errorProblems(tree, err), nil
	}
	d := &configDecoder{tree: tree, reader: reader, bad: map[string]bool{}}
	carrier := defaultCarrier()
	if err := reader.Decode("", &carrier); err != nil {
		for _, p := range errorProblems(tree, err) {
			d.add(p)
		}
	}
	return d.build(&carrier), d.problems, d.bad
}

// errorProblems gives one problem for each failure of err, which speed returns
// either alone or as an errors.Join of several.
func errorProblems(tree map[string]any, err error) []ConfigProblem {
	members := []error{err}
	var joined interface{ Unwrap() []error }
	if errors.As(err, &joined) {
		members = joined.Unwrap()
	}
	problems := make([]ConfigProblem, 0, len(members))
	for _, member := range members {
		problems = append(problems, errorProblem(tree, member))
	}
	return problems
}

// errorProblem turns a failure speed reports into a problem; a *config.KeyError
// names its key.
func errorProblem(tree map[string]any, err error) ConfigProblem {
	var ke *config.KeyError
	if !errors.As(err, &ke) || ke.Path == "" {
		return ConfigProblem{Requirement: err.Error(), cause: err}
	}
	p := ConfigProblem{Key: ke.Path, Value: writtenValue(tree, ke.Path)}
	switch {
	case errors.Is(ke, config.ErrMissingRequired):
		p.Requirement = "required: " + typeRequirement(ke.Expected)
	case errors.Is(ke, config.ErrTypeMismatch):
		p.Requirement = typeRequirement(ke.Expected)
	case errors.Is(ke, config.ErrConstraintViolated):
		p.Requirement = ke.Expected
	case errors.Is(ke, config.ErrMalformedConfig) && len(ke.Spelled) == 2:
		p.Requirement = fmt.Sprintf("given once, but the document gives it as %q and as %q", ke.Spelled[0], ke.Spelled[1])
	case errors.Is(ke, config.ErrUnknownKey) && isConfigSection(ke.Path):
		p.Requirement = requireSection
	case errors.Is(ke, config.ErrUnknownKey):
		p.Requirement = requireUnknownKey
	default:
		p.Requirement = ke.Error()
	}
	return p
}

// typeRequirement describes a type speed names in KeyError.Expected; a name it
// does not know is returned as it is.
func typeRequirement(expected string) string {
	switch expected {
	case "string":
		return "a string"
	case "int", "int64":
		return "a whole number"
	case "time.Duration":
		return "a duration such as 30s, 5m or 1h"
	case "[]string":
		return "a list of strings"
	case "map[string]string":
		return "a mapping of names to strings"
	}
	return expected
}

func isConfigSection(path string) bool {
	for key := range configItems() {
		if strings.HasPrefix(key, path+".") {
			return true
		}
	}
	return false
}

// writtenValue renders the value the document gives at key. A key may be
// written with dots inside one mapping key, so every split of the path is
// tried.
func writtenValue(tree map[string]any, key string) string {
	value, found := lookupWritten(tree, key)
	if !found || value == nil {
		return "(not set)"
	}
	switch v := value.(type) {
	case map[string]any:
		return "mapping"
	case []any:
		return "list"
	case string:
		if v == "" {
			return `""`
		}
		return v
	}
	return fmt.Sprint(value)
}

func lookupWritten(tree map[string]any, key string) (any, bool) {
	if value, found := tree[key]; found {
		return value, true
	}
	for at := range len(key) {
		if key[at] != '.' {
			continue
		}
		if section, ok := tree[key[:at]].(map[string]any); ok {
			if value, found := lookupWritten(section, key[at+1:]); found {
				return value, true
			}
		}
	}
	return nil, false
}

// configDecoder checks the decoded values and collects the problems. A key
// that already has a problem is not checked again, so each key has at most
// one problem and later checks see only usable values.
type configDecoder struct {
	tree     map[string]any
	reader   config.Reader
	bad      map[string]bool
	problems []ConfigProblem
}

func (d *configDecoder) add(p ConfigProblem) {
	if p.Key != "" {
		if d.bad[p.Key] {
			return
		}
		d.bad[p.Key] = true
	}
	d.problems = append(d.problems, p)
}

func (d *configDecoder) problem(key, requirement string) {
	d.add(ConfigProblem{Key: key, Value: writtenValue(d.tree, key), Requirement: requirement})
}

// check records a problem for key when ok is false, and reports whether the
// value is usable.
func (d *configDecoder) check(key string, ok bool, requirement string) bool {
	if d.bad[key] {
		return false
	}
	if !ok {
		d.problem(key, requirement)
	}
	return ok
}

func (d *configDecoder) given(key string) bool {
	layer, err := config.EffectiveLayer(d.reader, key)
	return err == nil && layer == config.LayerPrimary
}

func (d *configDecoder) build(c *configCarrier) Config {
	paths := d.buildPaths(&c.Paths)
	network := d.buildNetwork(&c.Network)
	sandbox := d.buildSandbox(&c.Sandbox, paths.ProgramDir)
	return Config{
		Paths:        paths,
		MountSources: d.mountSources(&paths),
		Network:      network,
		Sandbox:      sandbox,
		Sessions: SessionsConfig{
			CheckInterval:               c.Sessions.CheckInterval,
			LeftoverSandboxGrace:        c.Sessions.LeftoverSandboxGrace,
			AssistantSilentFor:          c.Sessions.AssistantSilentFor,
			AssistantStopGrace:          c.Sessions.AssistantStopGrace,
			AssistantInvalidResultLimit: c.Sessions.AssistantInvalidResultLimit,
			TranscriptRetentionDays:     c.Sessions.TranscriptRetentionDays,
		},
		Telemetry: TelemetryConfig{
			RawEventRetention: c.Telemetry.RawEventRetention,
			CommandTextLimit:  c.Telemetry.CommandTextLimit,
			QueueLimit:        c.Telemetry.QueueLimit,
			RequestSizeLimit:  c.Telemetry.RequestSizeLimit,
		},
		Database: DatabaseConfig{SlowStatementThreshold: c.Database.SlowStatementThreshold},
		Log: LogConfig{
			Level:     c.Log.Level,
			MaxSizeMB: c.Log.MaxSizeMB,
			MaxFiles:  c.Log.MaxFiles,
		},
	}
}

func (d *configDecoder) buildPaths(c *pathsCarrier) PathsConfig {
	p := PathsConfig{
		DataDir:         d.dataDir(c.DataDir),
		ProgramDir:      d.absolute(keyProgramDir, c.ProgramDir),
		ProjectRoots:    d.projectRoots(c.ProjectRoots),
		ServiceDir:      d.absolute(keyServiceDir, c.ServiceDir),
		MemoryRoot:      d.absolute(keyMemoryRoot, c.MemoryRoot),
		ClaudeConfigDir: d.homeDefault(keyClaudeConfigDir, c.ClaudeConfigDir, ".claude"),
		CredentialsDir:  d.absolute(keyCredentialsDir, c.CredentialsDir),
		KnownHosts:      d.homeDefault(keyKnownHosts, c.KnownHosts, ".ssh", "known_hosts"),
		SSHAgent:        d.sshAgent(c.SSHAgent),
	}
	switch {
	case d.given(keyEncryptionKeyFile):
		p.EncryptionKeyFile = d.absolute(keyEncryptionKeyFile, c.EncryptionKeyFile)
	case !d.bad[keyDataDir]:
		p.EncryptionKeyFile = filepath.Join(p.DataDir, encryptionKeyFileName)
	}
	return p
}

func (d *configDecoder) absolute(key, value string) string {
	d.check(key, filepath.IsAbs(value), requireAbsolutePath)
	return filepath.Clean(value)
}

func (d *configDecoder) dataDir(value string) string {
	dir := d.absolute(keyDataDir, value)
	d.check(keyDataDir, !strings.Contains(dir, "?"), requireNoQuestionMark)
	return dir
}

func (d *configDecoder) homeDefault(key, value string, elem ...string) string {
	if d.given(key) {
		return d.absolute(key, value)
	}
	home, err := os.UserHomeDir()
	if !d.check(key, err == nil && filepath.IsAbs(home), requireHomeDirectory) {
		return ""
	}
	return filepath.Join(append([]string{home}, elem...)...)
}

func (d *configDecoder) projectRoots(given map[string]string) map[string]string {
	roots := make(map[string]string, len(given))
	if d.bad[keyProjectRoots] {
		return roots
	}
	for _, name := range slices.Sorted(maps.Keys(given)) {
		key := keyProjectRoots + "." + name
		if d.check(key, projectRootNamePattern.MatchString(name), requireProjectRootName) {
			roots[name] = d.absolute(key, given[name])
		}
	}
	return roots
}

func (d *configDecoder) sshAgent(c sshAgentCarrier) *SSHAgent {
	if d.bad[keySSHAgentName] || d.bad[keySSHAgentSocket] {
		return nil
	}
	nameGiven, socketGiven := d.given(keySSHAgentName), d.given(keySSHAgentSocket)
	switch {
	case !nameGiven && !socketGiven:
		return nil
	case !socketGiven:
		d.problem(keySSHAgentSocket, requireSSHAgentSocket)
		return nil
	case !nameGiven:
		d.problem(keySSHAgentName, requireSSHAgentWithName)
		return nil
	}
	nameOK := d.check(keySSHAgentName, sshAgentNamePattern.MatchString(c.Name), requireSSHAgentName)
	socket := d.absolute(keySSHAgentSocket, c.Socket)
	if !nameOK || d.bad[keySSHAgentSocket] {
		return nil
	}
	return &SSHAgent{Name: c.Name, Socket: socket}
}

func (d *configDecoder) buildNetwork(c *networkCarrier) NetworkConfig {
	d.check(keySandboxNetwork, sandboxNetworkPattern.MatchString(c.SandboxNetwork), requireSandboxNetwork)
	d.check(keyDrainTimeout, c.DrainTimeout > minDrainTimeout, requireDrainTimeout)
	listen := d.address(keyListenAddress, c.ListenAddress)
	return NetworkConfig{
		ListenAddress:        listen,
		BrowserListenAddress: d.browserAddress(c.BrowserListenAddress, listen),
		SandboxAddress:       d.address(keySandboxAddress, c.SandboxAddress),
		SandboxNetwork:       c.SandboxNetwork,
		DrainTimeout:         c.DrainTimeout,
		WriteTimeout:         c.WriteTimeout,
	}
}

func (d *configDecoder) browserAddress(text string, listen netip.AddrPort) netip.AddrPort {
	address, err := netip.ParseAddrPort(text)
	d.check(keyBrowserListenAddress,
		err == nil && address.Port() != 0 && address.Addr().IsLoopback() && (d.bad[keyListenAddress] || address != listen),
		requireBrowserAddress)
	return address
}

func (d *configDecoder) address(key, text string) netip.AddrPort {
	if d.bad[key] {
		return netip.AddrPort{}
	}
	address, err := netip.ParseAddrPort(text)
	switch {
	case err != nil:
		d.problem(key, requireAddress)
	case address.Port() == 0:
		d.problem(key, requirePort)
	case address.Addr().IsUnspecified():
		d.problem(key, requireSpecified)
	case address.Addr().IsLoopback():
		d.problem(key, requireNotLoopback)
	}
	return address
}

func (d *configDecoder) buildSandbox(c *sandboxCarrier, programDir string) SandboxConfig {
	d.check(keyDeployment, deploymentPattern.MatchString(c.Deployment), requireDeployment)
	dockerHostOK := c.DockerHost == ""
	if !dockerHostOK {
		_, err := client.ParseHostURL(c.DockerHost)
		dockerHostOK = err == nil
	}
	d.check(keyDockerHost, dockerHostOK, requireDockerHost)
	d.checkDefaultImage(c)
	return SandboxConfig{
		DefaultImage:      c.DefaultImage,
		AllowedImages:     slices.Clone(c.AllowedImages),
		Deployment:        c.Deployment,
		Supervisors:       d.programs(keySupervisors, c.Supervisors, programDir, supervisorFileName),
		Helpers:           d.programs(keyHelpers, c.Helpers, programDir, credentialHelperFileName),
		HelperRetry:       c.HelperRetry,
		DockerHost:        c.DockerHost,
		ReconcileInterval: c.ReconcileInterval,
		MaxSandboxes:      c.MaxSandboxes,
	}
}

// checkDefaultImage parses the allow-list and checks that the default image is
// allowed by it. The matching rules are speed's; a setting that already has a
// problem, or a list that does not parse, takes no part in the membership
// check.
func (d *configDecoder) checkDefaultImage(c *sandboxCarrier) {
	if d.bad[keyAllowedImages] {
		return
	}
	policy, err := sandbox.ParseImagePolicy(c.AllowedImages)
	if !d.check(keyAllowedImages, err == nil, oneLine(err)) || d.bad[keyDefaultImage] {
		return
	}
	allowed, err := policy.Allows(c.DefaultImage)
	switch {
	case err != nil:
		d.problem(keyDefaultImage, oneLine(err))
	case !allowed:
		d.problem(keyDefaultImage, "allowed by "+keyAllowedImages+" ("+strings.Join(c.AllowedImages, ", ")+")")
	}
}

// oneLine is the text of err on one line; a joined error becomes its messages
// separated by "; ". A nil error gives an empty text.
func oneLine(err error) string {
	if err == nil {
		return ""
	}
	return strings.ReplaceAll(err.Error(), "\n", "; ")
}

// programs checks a map from architecture to program path; when the key is
// not given, the default is the named file in the program directory for the
// running architecture.
func (d *configDecoder) programs(key string, given map[string]string, programDir, file string) map[string]string {
	if d.bad[key] {
		return nil
	}
	entries := given
	switch {
	case d.given(key):
		if !d.check(key, len(given) > 0, requireNotEmpty) {
			return nil
		}
	case d.bad[keyProgramDir]:
		return nil
	default:
		entries = map[string]string{runtime.GOARCH: filepath.Join(programDir, file)}
	}
	out := make(map[string]string, len(entries))
	for _, arch := range slices.Sorted(maps.Keys(entries)) {
		entryKey := key + "." + arch
		if d.check(entryKey, arch == "amd64" || arch == "arm64", requireArchitecture) {
			out[arch] = d.absolute(entryKey, entries[arch])
		}
	}
	return out
}
