package host

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
)

const exampleConfigPath = "../../deploy/config.example.yaml"

func TestExampleConfigDecodes(t *testing.T) {
	ctx := context.Background()
	t.Setenv("HOME", t.TempDir())
	path, err := filepath.Abs(exampleConfigPath)
	if err != nil {
		t.Fatalf("resolve %s: %v", exampleConfigPath, err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read the sample: %v", err)
	}

	t.Run("decodes", func(t *testing.T) {
		cfg, err := DecodeConfig(ctx, data)
		if err != nil {
			t.Fatalf("DecodeConfig(sample) = %v", err)
		}
		if cfg.Paths.ProgramDir == "" || len(cfg.Paths.ProjectRoots) == 0 {
			t.Errorf("paths = %+v, want a program directory and a project root", cfg.Paths)
		}
		for arch, programs := range map[string]map[string]string{
			"supervisors": cfg.Sandbox.Supervisors,
			"helpers":     cfg.Sandbox.Helpers,
		} {
			for _, want := range []string{"amd64", "arm64"} {
				if programs[want] == "" {
					t.Errorf("sandbox.%s has no %s entry: %v", arch, want, programs)
				}
			}
		}
	})

	t.Run("a misspelt key fails", func(t *testing.T) {
		bad := bytes.Replace(data, []byte("  data-dir:"), []byte("  data-dri:"), 1)
		if bytes.Equal(bad, data) {
			t.Fatal("the sample has no data-dir key to misspell")
		}
		_, err := DecodeConfig(ctx, bad)
		ce := configError(t, err)
		keys := map[string]bool{}
		for _, p := range ce.Problems {
			keys[p.Key] = true
		}
		for _, key := range []string{"paths.data-dri"} {
			if !keys[key] {
				t.Errorf("problems = %v, want one for %s", ce.Problems, key)
			}
		}
	})

	t.Run("an empty file fails", func(t *testing.T) {
		if _, err := DecodeConfig(ctx, nil); err == nil {
			t.Fatal("DecodeConfig(empty) succeeded, want missing required keys")
		}
	})
}
