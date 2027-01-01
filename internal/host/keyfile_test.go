package host

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
)

func dbSetupKey(t *testing.T, setup *DatabaseSetup) string {
	t.Helper()
	section, _ := setup.DBSection()["sqlite"].(map[string]any)
	key, ok := section["encryption-key"].(string)
	if !ok {
		t.Fatalf("DBSection has no encryption-key string: %v", setup.DBSection())
	}
	return key
}

func dbFileMode(t *testing.T, path string) fs.FileMode {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return info.Mode().Perm()
}

func dbWriteFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func dbReadFile(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// TestKeyFile checks how PrepareDatabase reads, validates and generates the
// encryption key file.
func TestKeyFile(t *testing.T) {
	generated := regexp.MustCompile(`^[0-9a-f]{64}$`)

	t.Run("generated once", func(t *testing.T) {
		root := t.TempDir()
		dataDir := filepath.Join(root, "data")
		keyFile := filepath.Join(root, "keys", "encryption.key")
		setup, err := PrepareDatabase(dataDir, keyFile)
		if err != nil {
			t.Fatal(err)
		}
		key := dbSetupKey(t, setup)
		if !generated.MatchString(key) {
			t.Errorf("generated key %q is not 64 lowercase hexadecimal characters", key)
		}
		first := dbReadFile(t, keyFile)
		if string(first) != key+"\n" {
			t.Errorf("key file holds %q, want the key and a newline", first)
		}
		if mode := dbFileMode(t, keyFile); mode != 0o600 {
			t.Errorf("key file mode = %o, want 600", mode)
		}
		if mode := dbFileMode(t, filepath.Dir(keyFile)); mode != 0o700 {
			t.Errorf("key directory mode = %o, want 700", mode)
		}
		again, err := PrepareDatabase(dataDir, keyFile)
		if err != nil {
			t.Fatal(err)
		}
		if got := dbSetupKey(t, again); got != key {
			t.Errorf("second call key = %q, want %q", got, key)
		}
		if second := dbReadFile(t, keyFile); !bytes.Equal(second, first) {
			t.Errorf("key file changed on the second call: %q, was %q", second, first)
		}
	})

	t.Run("surrounding whitespace is not part of the key", func(t *testing.T) {
		for name, tc := range map[string]struct{ content, key string }{
			"spaces and newlines": {" \t0123456789abcdefXYZ \n\n", "0123456789abcdefXYZ"},
			"fourteen bytes":      {"abcdefghijklmn\n", "abcdefghijklmn"},
			"multibyte UTF-8":     {"key-\u00e9\u00e8\u00ea-0123\n", "key-\u00e9\u00e8\u00ea-0123"},
		} {
			t.Run(name, func(t *testing.T) {
				root := t.TempDir()
				keyFile := filepath.Join(root, "encryption.key")
				dbWriteFile(t, keyFile, tc.content)
				setup, err := PrepareDatabase(filepath.Join(root, "data"), keyFile)
				if err != nil {
					t.Fatal(err)
				}
				if got := dbSetupKey(t, setup); got != tc.key {
					t.Errorf("key = %q, want %q", got, tc.key)
				}
				if got := dbReadFile(t, keyFile); string(got) != tc.content {
					t.Errorf("key file changed: %q, was %q", got, tc.content)
				}
			})
		}
	})

	t.Run("invalid contents are refused", func(t *testing.T) {
		for name, tc := range map[string]struct{ content, rule string }{
			"empty":             {"", "empty"},
			"whitespace only":   {" \n\t \n", "empty"},
			"thirteen bytes":    {"abcdefghijklm\n", "at least 14 bytes"},
			"invalid UTF-8":     {"abcdefghijklmnop\xff\n", "valid UTF-8"},
			"control character": {"abcdefgh\x07ijklmnop\n", "control characters"},
		} {
			t.Run(name, func(t *testing.T) {
				root := t.TempDir()
				keyFile := filepath.Join(root, "encryption.key")
				dbWriteFile(t, keyFile, tc.content)
				_, err := PrepareDatabase(filepath.Join(root, "data"), keyFile)
				if err == nil {
					t.Fatal("PrepareDatabase accepted the key file")
				}
				if !strings.Contains(err.Error(), keyFile) || !strings.Contains(err.Error(), tc.rule) {
					t.Errorf("error %q does not name %s and the rule %q", err, keyFile, tc.rule)
				}
				if got := dbReadFile(t, keyFile); string(got) != tc.content {
					t.Errorf("key file changed: %q, was %q", got, tc.content)
				}
				if mode := dbFileMode(t, keyFile); mode != 0o600 {
					t.Errorf("key file mode changed to %o", mode)
				}
			})
		}
	})

	t.Run("missing next to a database with content", func(t *testing.T) {
		root := t.TempDir()
		dataDir := filepath.Join(root, "data")
		dbFile := filepath.Join(dataDir, "deepflow.db")
		dbWriteFile(t, dbFile, "SQLite format 3\x00")
		keyFile := filepath.Join(root, "keys", "encryption.key")
		_, err := PrepareDatabase(dataDir, keyFile)
		if err == nil {
			t.Fatal("PrepareDatabase generated a key next to a database with content")
		}
		if !strings.Contains(err.Error(), keyFile) || !strings.Contains(err.Error(), dbFile) {
			t.Errorf("error %q does not name %s and %s", err, keyFile, dbFile)
		}
		if _, err := os.Stat(filepath.Dir(keyFile)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("the key directory was created or cannot be checked: %v", err)
		}
	})

	t.Run("missing next to an empty database", func(t *testing.T) {
		root := t.TempDir()
		dataDir := filepath.Join(root, "data")
		dbWriteFile(t, filepath.Join(dataDir, "deepflow.db"), "")
		keyFile := filepath.Join(root, "encryption.key")
		setup, err := PrepareDatabase(dataDir, keyFile)
		if err != nil {
			t.Fatal(err)
		}
		if key := dbSetupKey(t, setup); !generated.MatchString(key) || string(dbReadFile(t, keyFile)) != key+"\n" {
			t.Errorf("key %q was not generated into %s", key, keyFile)
		}
	})

	t.Run("directory at the key path", func(t *testing.T) {
		root := t.TempDir()
		keyFile := filepath.Join(root, "encryption.key")
		if err := os.Mkdir(keyFile, 0o700); err != nil {
			t.Fatal(err)
		}
		_, err := PrepareDatabase(filepath.Join(root, "data"), keyFile)
		if err == nil || !strings.Contains(err.Error(), keyFile) {
			t.Errorf("PrepareDatabase error = %v, want one naming %s", err, keyFile)
		}
	})

	t.Run("concurrent creation", func(t *testing.T) {
		root := t.TempDir()
		dataDir := filepath.Join(root, "data")
		keyFile := filepath.Join(root, "keys", "encryption.key")
		const callers = 16
		setups := make([]*DatabaseSetup, callers)
		errs := make([]error, callers)
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := range callers {
			wg.Go(func() {
				<-start
				setups[i], errs[i] = PrepareDatabase(dataDir, keyFile)
			})
		}
		close(start)
		wg.Wait()
		keys := make([]string, callers)
		for i := range callers {
			if errs[i] != nil {
				t.Fatalf("caller %d: %v", i, errs[i])
			}
			keys[i] = dbSetupKey(t, setups[i])
			if keys[i] != keys[0] {
				t.Errorf("caller %d got key %q, caller 0 got %q", i, keys[i], keys[0])
			}
		}
		if got := string(dbReadFile(t, keyFile)); got != keys[0]+"\n" {
			t.Errorf("key file holds %q, want %q and a newline", got, keys[0])
		}
		entries, err := os.ReadDir(filepath.Dir(keyFile))
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 1 || entries[0].Name() != "encryption.key" {
			var names []string
			for _, e := range entries {
				names = append(names, e.Name())
			}
			t.Errorf("key directory holds %v, want only encryption.key", names)
		}
	})
}
