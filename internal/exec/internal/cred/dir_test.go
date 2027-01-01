package cred

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/wangzw/deepflow/internal/exec"
)

func TestReadCredentialDir(t *testing.T) {
	s := newService(t)
	dir := s.opts.CredentialDir
	write := func(t *testing.T, name string, content []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	read := func(t *testing.T, name string) (fileState, []byte) {
		t.Helper()
		d, err := s.openCredentialDir()
		if err != nil {
			t.Fatal(err)
		}
		defer d.close()
		return d.read(name)
	}
	wantPresent := func(t *testing.T, name string, want []byte) {
		t.Helper()
		state, got := read(t, name)
		if state != filePresent {
			t.Fatalf("state %v, want present", state)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("value of %d bytes differs from the %d bytes expected", len(got), len(want))
		}
	}
	wantState := func(t *testing.T, name string, want fileState) {
		t.Helper()
		if state, _ := read(t, name); state != want {
			t.Fatalf("state %v, want %v", state, want)
		}
	}

	t.Run("present", func(t *testing.T) {
		write(t, "PLAIN", []byte("s3cr3t"))
		wantPresent(t, "PLAIN", []byte("s3cr3t"))
	})
	t.Run("one trailing line feed removed", func(t *testing.T) {
		write(t, "LF", []byte("s3cr3t\n"))
		wantPresent(t, "LF", []byte("s3cr3t"))
	})
	t.Run("trailing carriage return and line feed removed", func(t *testing.T) {
		write(t, "CRLF", []byte("s3cr3t\r\n"))
		wantPresent(t, "CRLF", []byte("s3cr3t"))
	})
	t.Run("second trailing line feed kept", func(t *testing.T) {
		write(t, "LF2", []byte("s3cr3t\n\n"))
		wantPresent(t, "LF2", []byte("s3cr3t\n"))
	})
	t.Run("64 KiB present", func(t *testing.T) {
		v := bytes.Repeat([]byte("a"), maxFileSize)
		write(t, "LIMIT", v)
		wantPresent(t, "LIMIT", v)
	})
	t.Run("absent", func(t *testing.T) {
		wantState(t, "ABSENT", fileAbsent)
	})
	t.Run("more than 64 KiB unreadable", func(t *testing.T) {
		write(t, "LARGE", bytes.Repeat([]byte("a"), maxFileSize+1))
		wantState(t, "LARGE", fileUnreadable)
	})
	t.Run("NUL byte unreadable", func(t *testing.T) {
		write(t, "NUL", []byte("s3\x00cr3t"))
		wantState(t, "NUL", fileUnreadable)
	})
	t.Run("symbolic link unreadable", func(t *testing.T) {
		target := filepath.Join(t.TempDir(), "target")
		if err := os.WriteFile(target, []byte("s3cr3t"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, filepath.Join(dir, "LINK")); err != nil {
			t.Fatal(err)
		}
		wantState(t, "LINK", fileUnreadable)
	})
	t.Run("dangling symbolic link unreadable", func(t *testing.T) {
		if err := os.Symlink(filepath.Join(t.TempDir(), "missing"), filepath.Join(dir, "DANGLING")); err != nil {
			t.Fatal(err)
		}
		wantState(t, "DANGLING", fileUnreadable)
	})
	t.Run("directory unreadable", func(t *testing.T) {
		if err := os.Mkdir(filepath.Join(dir, "SUBDIR"), 0o700); err != nil {
			t.Fatal(err)
		}
		wantState(t, "SUBDIR", fileUnreadable)
	})
	t.Run("named pipe unreadable without blocking", func(t *testing.T) {
		if err := unix.Mkfifo(filepath.Join(dir, "FIFO"), 0o600); err != nil {
			t.Fatal(err)
		}
		done := make(chan fileState, 1)
		go func() {
			d, err := s.openCredentialDir()
			if err != nil {
				done <- 0
				return
			}
			defer d.close()
			state, _ := d.read("FIFO")
			done <- state
		}()
		select {
		case state := <-done:
			if state != fileUnreadable {
				t.Fatalf("state %v, want unreadable", state)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("reading a named pipe blocked")
		}
	})
	t.Run("file without read permission unreadable", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root reads files without read permission")
		}
		write(t, "NOPERM", []byte("s3cr3t"))
		if err := os.Chmod(filepath.Join(dir, "NOPERM"), 0); err != nil {
			t.Fatal(err)
		}
		wantState(t, "NOPERM", fileUnreadable)
	})
	t.Run("missing directory is an error", func(t *testing.T) {
		missing := filepath.Join(t.TempDir(), "missing")
		s := New(exec.Options{CredentialDir: missing}, nil, nil)
		if d, err := s.openCredentialDir(); err == nil {
			d.close()
			t.Fatal("opening a missing directory succeeded")
		} else {
			if !errors.Is(err, unix.ENOENT) {
				t.Fatalf("error %q is not ENOENT", err)
			}
			if !strings.Contains(err.Error(), "open the credential directory") {
				t.Fatalf("error %q lacks the fixed text", err)
			}
			if strings.Contains(err.Error(), missing) {
				t.Fatalf("error %q names the host directory", err)
			}
		}
	})
	t.Run("file in place of the directory is an error", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "file")
		if err := os.WriteFile(file, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		s := New(exec.Options{CredentialDir: file}, nil, nil)
		if d, err := s.openCredentialDir(); err == nil {
			d.close()
			t.Fatal("opening a regular file as the directory succeeded")
		}
	})
}
