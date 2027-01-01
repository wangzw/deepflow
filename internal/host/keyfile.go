package host

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	// minKeyBytes is the shortest encryption-key speed's db module accepts.
	minKeyBytes       = 14
	generatedKeyBytes = 32
)

// encryptionKey returns the database encryption key held in keyFile. A
// missing keyFile is generated when dbFile is missing or empty and refused
// when dbFile has content.
func encryptionKey(keyFile, dbFile string) (string, error) {
	info, err := os.Stat(keyFile)
	switch {
	case err == nil && !info.Mode().IsRegular():
		return "", fmt.Errorf("host: encryption key file %s is not a regular file", keyFile)
	case err == nil:
		return readKey(keyFile)
	case !errors.Is(err, fs.ErrNotExist):
		return "", fmt.Errorf("host: encryption key file %s: %w", keyFile, err)
	}
	db, err := os.Stat(dbFile)
	switch {
	case err == nil && db.Size() > 0:
		return "", fmt.Errorf("host: encryption key file %s is missing while database %s has content; "+
			"a new key cannot read the values already encrypted, so put the original key file back", keyFile, dbFile)
	case err != nil && !errors.Is(err, fs.ErrNotExist):
		return "", fmt.Errorf("host: database file %s: %w", dbFile, err)
	}
	return createKey(keyFile)
}

func readKey(keyFile string) (string, error) {
	raw, err := os.ReadFile(filepath.Clean(keyFile))
	if err != nil {
		return "", fmt.Errorf("host: reading encryption key file %s: %w", keyFile, err)
	}
	key := strings.TrimSpace(string(raw))
	if broken := keyRuleBroken(key); broken != "" {
		return "", fmt.Errorf("host: encryption key file %s: %s", keyFile, broken)
	}
	return key, nil
}

// keyRuleBroken returns the rule key breaks, or "" when it breaks none.
func keyRuleBroken(key string) string {
	switch {
	case key == "":
		return "the key is empty once leading and trailing whitespace is removed"
	case !utf8.ValidString(key):
		return "the key must be valid UTF-8"
	case strings.ContainsFunc(key, unicode.IsControl):
		return "the key must not contain control characters"
	case len(key) < minKeyBytes:
		return fmt.Sprintf("the key must be at least %d bytes once leading and trailing whitespace is removed", minKeyBytes)
	}
	return ""
}

// createKey writes a new key to keyFile unless another creator wrote it first,
// in which case the key already there is returned.
func createKey(keyFile string) (string, error) {
	raw := make([]byte, generatedKeyBytes)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("host: generating an encryption key: %w", err)
	}
	key := hex.EncodeToString(raw)
	dir := filepath.Dir(keyFile)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("host: creating the directory of encryption key file %s: %w", keyFile, err)
	}
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(keyFile)+".*")
	if err != nil {
		return "", fmt.Errorf("host: creating encryption key file %s: %w", keyFile, err)
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	_, err = tmp.WriteString(key + "\n")
	if err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return "", fmt.Errorf("host: writing encryption key file %s: %w", keyFile, err)
	}
	// A link, unlike a rename, fails when keyFile exists, so a concurrent creator's key is never replaced.
	err = os.Link(tmp.Name(), keyFile)
	if errors.Is(err, fs.ErrExist) {
		return readKey(keyFile)
	}
	if err == nil {
		err = syncDir(dir)
	}
	if err != nil {
		return "", fmt.Errorf("host: creating encryption key file %s: %w", keyFile, err)
	}
	return key, nil
}

func syncDir(dir string) error {
	d, err := os.Open(filepath.Clean(dir))
	if err != nil {
		return err
	}
	err = d.Sync()
	if closeErr := d.Close(); err == nil {
		err = closeErr
	}
	return err
}
