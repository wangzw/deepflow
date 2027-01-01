package lifecycle

import (
	"maps"
	"strconv"
	"strings"

	"github.com/vislake/speed/pkg/sandbox"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
)

// The label keys and the key format are stored in the sandbox module: a change leaves the backend
// sandboxes that already exist unrecognised.
const (
	labelSandbox      = "deepflow.exec/sandbox"
	labelProject      = "deepflow.exec/project"
	labelKind         = "deepflow.exec/kind"
	callerLabelPrefix = "deepflow.label/"
)

// backendKey is the sandbox module's idempotency key of the sandbox's backend number seq.
func backendKey(id ids.SandboxID, seq int) string {
	return "exec-" + string(id) + "-" + strconv.Itoa(seq)
}

// declaration returns the sandbox module's declaration of rec's backend number seq. A host path
// in no mount source is *exec.MountRejectedError and an error of Tools.Declare is
// *exec.PrepareError with exec.StepTools.
func (s *Service) declaration(rec SandboxRecord, seq int, p port.Prepared) (sandbox.Declaration, error) {
	mounts := make([]sandbox.Mount, 0, len(rec.Declaration.Mounts)+1)
	for _, m := range rec.Declaration.Mounts {
		bm, ok := s.backendMount(m)
		if !ok {
			return sandbox.Declaration{}, &exec.MountRejectedError{Dir: m.HostPath}
		}
		mounts = append(mounts, bm)
	}
	mounts = append(mounts, sandbox.Mount{Source: s.programSource, Target: exec.ProgramDir, ReadOnly: true})
	d := sandbox.Declaration{
		IdempotencyKey: backendKey(rec.ID, seq),
		Image:          rec.Declaration.Image,
		User:           sandbox.User{UID: s.cfg.UID, GID: s.cfg.GID},
		Mounts:         mounts,
		Env:            maps.Clone(rec.Declaration.Env),
		Calls:          p.Calls,
		Labels:         backendLabels(rec),
	}
	if err := s.cfg.Tools.Declare(&d); err != nil {
		return sandbox.Declaration{}, &exec.PrepareError{Step: exec.StepTools, Err: err}
	}
	return d, nil
}

// backendMount maps m to the mount source with the longest root that contains its host path.
func (s *Service) backendMount(m exec.Mount) (sandbox.Mount, bool) {
	var best *exec.MountSource
	for i := range s.cfg.MountSources {
		src := &s.cfg.MountSources[i]
		if within(m.HostPath, src.Root) && (best == nil || len(src.Root) > len(best.Root)) {
			best = src
		}
	}
	if best == nil {
		return sandbox.Mount{}, false
	}
	sub := strings.TrimPrefix(strings.TrimPrefix(m.HostPath, best.Root), "/")
	return sandbox.Mount{Source: best.Name, SubPath: sub, Target: m.HostPath, ReadOnly: m.ReadOnly}, true
}

// within reports whether the clean absolute path p is root or below it.
func within(p, root string) bool {
	return p == root || strings.HasPrefix(p, strings.TrimSuffix(root, "/")+"/")
}

// backendLabels returns the labels of rec's backend sandboxes: exec's own and the caller's.
func backendLabels(rec SandboxRecord) map[string]string {
	l := queryLabels(rec.Labels, rec.Project)
	l[labelSandbox] = string(rec.ID)
	l[labelKind] = string(rec.Kind)
	return l
}

// queryLabels returns the sandbox module's labels for the caller's labels and, when not empty,
// exec's project.
func queryLabels(caller map[string]string, project ids.ProjectID) map[string]string {
	l := make(map[string]string, len(caller)+3)
	for k, v := range caller {
		l[callerLabelPrefix+k] = v
	}
	if project != "" {
		l[labelProject] = string(project)
	}
	return l
}

// labelled is what the labels of a backend sandbox say. Sandbox is empty for a backend sandbox
// exec did not label; Labels is nil when the caller gave none.
type labelled struct {
	Sandbox ids.SandboxID
	Project ids.ProjectID
	Kind    exec.SandboxKind
	Labels  map[string]string
}

// readLabels reverses backendLabels; labels of neither exec nor the caller are dropped.
func readLabels(l map[string]string) labelled {
	out := labelled{
		Sandbox: ids.SandboxID(l[labelSandbox]),
		Project: ids.ProjectID(l[labelProject]),
		Kind:    exec.SandboxKind(l[labelKind]),
	}
	for k, v := range l {
		if name, ok := strings.CutPrefix(k, callerLabelPrefix); ok {
			if out.Labels == nil {
				out.Labels = map[string]string{}
			}
			out.Labels[name] = v
		}
	}
	return out
}
