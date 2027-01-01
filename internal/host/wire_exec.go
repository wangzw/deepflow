package host

import (
	"github.com/vislake/speed/pkg/core"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/exec"
	execassembly "github.com/wangzw/deepflow/internal/exec/assembly"
)

// wireExec returns exec's modules with the options of in.cfg, or an error
// naming every option that is not valid.
func wireExec(in wireInput) ([]core.Module, error) {
	o := execOptions(in.cfg)
	if err := o.Validate(); err != nil {
		return nil, err
	}
	return execassembly.Modules(o), nil
}

// execOptions returns exec's options for cfg: the paths, the SSH agent's name
// when one is given, every mount source by name with the project roots marked,
// and agent's session record directory and run-token prefix.
func execOptions(cfg Config) exec.Options {
	p := cfg.Paths
	o := exec.Options{
		DataDir:          p.DataDir,
		ProgramDir:       p.ProgramDir,
		ServiceDir:       p.ServiceDir,
		ClaudeConfigDir:  p.ClaudeConfigDir,
		MemoryDir:        p.MemoryRoot,
		SessionRecordDir: agent.SessionRecordDir(p.ClaudeConfigDir),
		CredentialDir:    p.CredentialsDir,
		KnownHosts:       p.KnownHosts,
		RunTokenPrefix:   agent.RunTokenVariablePrefix,
	}
	if p.SSHAgent != nil {
		o.SSHAgent = p.SSHAgent.Name
	}
	for _, s := range cfg.MountSources {
		o.MountSources = append(o.MountSources, exec.MountSource{Name: s.Name, Root: s.Root, Projects: !s.Auto})
	}
	return o
}
