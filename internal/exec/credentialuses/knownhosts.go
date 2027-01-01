// Package credentialuses implements exec.CredentialUses over the credential module's audit rows.
package credentialuses

import (
	"bufio"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// Names maps a server host key fingerprint ("SHA256:" and the unpadded base64 of the SHA-256 of the
// key blob) to the host name a known_hosts file lists it under.
type Names map[string]string

// Lookup returns the name listed for fingerprint.
func (n Names) Lookup(fingerprint string) (string, bool) {
	name, ok := n[fingerprint]
	return name, ok
}

// HostNames reads the known_hosts file at path. A missing file or an empty path gives an empty
// result; lines that cannot be used are skipped. Only a failure to open or read an existing file is
// an error: its text names the file by its role, without the path, and it wraps the operating
// system's error.
func HostNames(path string) (Names, error) {
	names := Names{}
	if path == "" {
		return names, nil
	}
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return names, nil
		}
		return nil, &fixedError{text: "open the directory of the known_hosts file", cause: err}
	}
	defer func() { _ = root.Close() }()
	f, err := root.Open(filepath.Base(path))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return names, nil
		}
		return nil, &fixedError{text: "open the known_hosts file", cause: err}
	}
	defer func() { _ = f.Close() }()

	r := bufio.NewReader(f)
	for {
		line, err := r.ReadString('\n')
		if name, fp, ok := parseKnownHostsLine(line); ok {
			if _, dup := names[fp]; !dup {
				names[fp] = name
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return names, nil
			}
			return nil, &fixedError{text: "read the known_hosts file", cause: err}
		}
	}
}

func parseKnownHostsLine(line string) (name, fingerprint string, ok bool) {
	fields := strings.Fields(line)
	if len(fields) < 3 || strings.HasPrefix(fields[0], "#") || strings.HasPrefix(fields[0], "@") {
		return "", "", false
	}
	for _, pattern := range strings.Split(fields[0], ",") {
		if pattern == "" || strings.HasPrefix(pattern, "|") || strings.HasPrefix(pattern, "!") ||
			strings.ContainsAny(pattern, "*?") {
			continue
		}
		name = pattern
		break
	}
	if name == "" {
		return "", "", false
	}
	blob, err := base64.StdEncoding.DecodeString(fields[2])
	if err != nil || len(blob) == 0 {
		return "", "", false
	}
	sum := sha256.Sum256(blob)
	return name, "SHA256:" + base64.RawStdEncoding.EncodeToString(sum[:]), true
}
