package credentialuses

import (
	"encoding/base64"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// The blob is the bytes "deepflow-known-hosts-blob"; the fingerprint is the SHA-256 of them in the
// form speed writes, computed outside Go with sha256sum and base64.
const (
	blobText        = "deepflow-known-hosts-blob"
	blobFingerprint = "SHA256:jbLlifo+jjrku570sw73QZ5+BPZKEf/u1l3Sdg5PJ44"
)

func blobField(text string) string {
	return base64.StdEncoding.EncodeToString([]byte(text))
}

func writeKnownHosts(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "known_hosts")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestKnownHostsFound(t *testing.T) {
	path := writeKnownHosts(t, "other.example ssh-ed25519 "+blobField("another")+"\n"+
		"git.example ssh-ed25519 "+blobField(blobText)+" comment\n")
	names, err := HostNames(path)
	if err != nil {
		t.Fatal(err)
	}
	if name, ok := names.Lookup(blobFingerprint); !ok || name != "git.example" {
		t.Fatalf("Lookup = %q, %v; want git.example", name, ok)
	}
}

func TestKnownHostsNotFound(t *testing.T) {
	dir := t.TempDir()
	cases := map[string]string{
		"absent fingerprint": writeKnownHosts(t, "h ssh-ed25519 "+blobField("x")+"\n"),
		"empty file":         writeKnownHosts(t, ""),
		"missing file":       filepath.Join(dir, "nope"),
		"missing directory":  filepath.Join(dir, "nodir", "known_hosts"),
		"empty path":         "",
	}
	for label, path := range cases {
		names, err := HostNames(path)
		if err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		if name, ok := names.Lookup(blobFingerprint); ok {
			t.Fatalf("%s: found %q", label, name)
		}
	}
}

func TestKnownHostsSkipsUnusable(t *testing.T) {
	key := blobField(blobText)
	lines := []string{
		"|1|c2FsdA==|aGFzaA== ssh-ed25519 " + key,
		"*.example ssh-ed25519 " + key,
		"host?.example ssh-ed25519 " + key,
		"!negated.example ssh-ed25519 " + key,
		"@revoked revoked.example ssh-ed25519 " + key,
		"@cert-authority ca.example ssh-ed25519 " + key,
		"# comment.example ssh-ed25519 " + key,
		"garbage",
		"bad.example ssh-ed25519 !!!notbase64",
		"",
	}
	path := writeKnownHosts(t, strings.Join(lines, "\n")+"\n")
	names, err := HostNames(path)
	if err != nil {
		t.Fatal(err)
	}
	if name, ok := names.Lookup(blobFingerprint); ok {
		t.Fatalf("unusable lines matched: %q", name)
	}

	path = writeKnownHosts(t, strings.Join(lines, "\n")+"\n*.a,!b,first.example,second.example ssh-ed25519 "+key+"\n"+
		"[host.example]:2222 ssh-ed25519 "+key)
	names, err = HostNames(path)
	if err != nil {
		t.Fatal(err)
	}
	if name, _ := names.Lookup(blobFingerprint); name != "first.example" {
		t.Fatalf("name = %q, want the first line's first plain name", name)
	}
}

// TestKnownHostsErrors checks that a known_hosts file that exists but cannot be opened or read is an
// error whose text names the file by its role, without its path or the operating system's text, and
// that the operating system's error still matches.
func TestKnownHostsErrors(t *testing.T) {
	dir := t.TempDir()
	plain := filepath.Join(dir, "plain")
	if err := os.WriteFile(plain, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	loop := filepath.Join(dir, "loop")
	if err := os.Mkdir(loop, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("known_hosts", filepath.Join(loop, "known_hosts")); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name, path, text string
		cause            error
	}{
		{"directory under a file", filepath.Join(plain, "sub", "known_hosts"), "open the directory of the known_hosts file", syscall.ENOTDIR},
		{"symbolic link loop", filepath.Join(loop, "known_hosts"), "open the known_hosts file", syscall.ELOOP},
		{"a directory", loop, "read the known_hosts file", syscall.EISDIR},
	}
	for _, c := range cases {
		_, err := HostNames(c.path)
		if err == nil {
			t.Errorf("%s: no error", c.name)
			continue
		}
		if strings.Contains(err.Error(), dir) || err.Error() != c.text {
			t.Errorf("%s: error text %q, want %q", c.name, err.Error(), c.text)
		}
		if !errors.Is(err, c.cause) {
			t.Errorf("%s: error %v does not wrap %v", c.name, err, c.cause)
		}
	}
}

func TestKnownHostsPortVerbatim(t *testing.T) {
	path := writeKnownHosts(t, "[host.example]:2222 ssh-ed25519 "+blobField(blobText))
	names, err := HostNames(path)
	if err != nil {
		t.Fatal(err)
	}
	if name, _ := names.Lookup(blobFingerprint); name != "[host.example]:2222" {
		t.Fatalf("name = %q", name)
	}
}

func TestKnownHostsFingerprintForm(t *testing.T) {
	path := writeKnownHosts(t, "h ssh-ed25519 "+blobField(blobText)+"\n")
	names, err := HostNames(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(names) != 1 {
		t.Fatalf("names = %v", names)
	}
	for fp := range names {
		if fp != blobFingerprint {
			t.Fatalf("fingerprint = %q, want %q", fp, blobFingerprint)
		}
	}
}
