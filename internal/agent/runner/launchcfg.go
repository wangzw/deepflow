package runner

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"path"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/claudecode"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/agent/results"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// messageFileName is the message file of a run, in its run directory.
const messageFileName = "message.md"

// sessionIDLabel separates the session ids derived from start keys from any
// other use of the hash.
const sessionIDLabel = "deepflow/agent/session-id/v1"

// launchConfig returns the launch configuration of a new session of owner. A
// project's sessions, the project assistant included, work in the project
// root; the global assistant works in the service directory. An empty image
// means the default image.
func (r *Runner) launchConfig(ctx context.Context, owner agent.Owner, image string) (port.LaunchConfig, error) {
	s := r.cfg.Settings
	if image == "" {
		image = s.DefaultImage
	}
	root, memory := s.ServiceDir, s.ServiceMemoryDir
	var env map[string]string
	if owner.Project != "" {
		dirs, err := r.cfg.External.ProjectDirs(ctx, owner.Project)
		if errors.Is(err, port.ErrUnknownProject) {
			return port.LaunchConfig{}, fmt.Errorf("%w: project %s is unknown", agent.ErrInvalidRequest, owner.Project)
		}
		if err != nil {
			return port.LaunchConfig{}, stepFailed("read the project directories", err)
		}
		root, memory = dirs.Root, dirs.Memory
		cache := path.Join(root, ".workflow", "cache")
		env = map[string]string{
			envXDGCache:   cache,
			envGoModCache: path.Join(cache, "go-mod"),
			envNPMCache:   path.Join(cache, "npm"),
		}
	}
	mounts := make([]port.Mount, 0, 3)
	for _, dir := range []string{root, memory, s.ClaudeConfigDir} {
		mounts = append(mounts, port.Mount{Host: dir, Sandbox: dir})
	}
	return port.LaunchConfig{Image: image, Mounts: mounts, WorkDir: root, MemoryDir: memory, Env: env}, nil
}

// runDir is the host path of a run's directory under the session's work
// directory.
func runDir(workDir string, session ids.SessionID, run ids.RunID) string {
	return path.Join(workDir, sessionsDir, string(session), string(run))
}

// messageFilePath is the host path of a run's message file.
func messageFilePath(workDir string, session ids.SessionID, run ids.RunID) string {
	return path.Join(runDir(workDir, session, run), messageFileName)
}

// firstInputText is the text of a run's first input, a function of the
// message file's host path alone.
func firstInputText(messageFile string) string {
	return "Read the message file at " + messageFile + " and follow it."
}

// runLaunchSpec is what differs between the launches of one service.
type runLaunchSpec struct {
	Kind        agent.SessionKind
	Session     ids.SessionID
	Run         ids.RunID
	Resume      bool
	SnapshotOff bool
	Brief       string
	Config      port.LaunchConfig
}

// runLaunch returns the launch of a run: the same spec and settings always
// give the same command and environment.
func (r *Runner) runLaunch(s runLaunchSpec) claudecode.Launch {
	cfg := r.cfg.Settings
	return claudecode.Launch{
		Kind: s.Kind, Session: s.Session, Resume: s.Resume, Brief: s.Brief, SnapshotOff: s.SnapshotOff,
		MCPURL: cfg.MCPURL, TokenVariable: tokenVariable(s.Run), TelemetryURL: cfg.TelemetryURL,
		MemoryDir: s.Config.MemoryDir, ConfigDir: cfg.ClaudeConfigDir, CleanupPeriodDays: cfg.CleanupPeriodDays,
		Env: map[string]string{
			envRunID:          string(s.Run),
			results.RunDirEnv: runDir(s.Config.WorkDir, s.Session, s.Run),
		},
	}
}

// sessionIDFromKey derives the id of the session a start with key creates:
// an RFC 9562 version 8 UUID from SHA-256 over a label, the tenant and the
// key, each with its length so the input is unambiguous. Every attempt with
// one key thus builds its command line for the same session.
func sessionIDFromKey(t tenant.ID, key ids.IdempotencyKey) ids.SessionID {
	h := sha256.New()
	for _, part := range []string{sessionIDLabel, string(t), string(key)} {
		_ = binary.Write(h, binary.BigEndian, uint64(len(part)))
		_, _ = h.Write([]byte(part))
	}
	b := h.Sum(nil)[:16]
	b[6] = b[6]&0x0f | 0x80
	b[8] = b[8]&0x3f | 0x80
	return ids.SessionID(fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]))
}
