package cred

import (
	"bytes"
	"errors"
	"fmt"
	"syscall"

	"golang.org/x/sys/unix"
)

// maxFileSize is the largest credential file that can be read.
const maxFileSize = 64 << 10

// fileState is what the credential directory holds for one name.
type fileState int

const (
	fileAbsent fileState = iota + 1
	fileUnreadable
	filePresent
)

// credentialDir is the credential directory opened for one call.
type credentialDir struct {
	fd int
}

// openCredentialDir opens the credential directory named in the options.
func (s *Service) openCredentialDir() (*credentialDir, error) {
	fd, err := unix.Open(s.opts.CredentialDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		var errno syscall.Errno
		if errors.As(err, &errno) {
			return nil, fmt.Errorf("open the credential directory: %w", errno)
		}
		return nil, errors.New("open the credential directory failed")
	}
	return &credentialDir{fd: fd}, nil
}

func (d *credentialDir) close() {
	_ = unix.Close(d.fd)
}

// read returns the state of the file of name, which must be a valid variable
// name, and the value when the file is present. The value is the content
// without one trailing line feed.
func (d *credentialDir) read(name string) (fileState, []byte) {
	fd, err := unix.Openat(d.fd, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if errors.Is(err, unix.ENOENT) {
		return fileAbsent, nil
	}
	if err != nil {
		return fileUnreadable, nil
	}
	defer func() { _ = unix.Close(fd) }()

	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG {
		return fileUnreadable, nil
	}
	buf := make([]byte, maxFileSize+1)
	n := 0
	for n < len(buf) {
		m, err := unix.Read(fd, buf[n:])
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return fileUnreadable, nil
		}
		if m == 0 {
			break
		}
		n += m
	}
	content := buf[:n]
	if n > maxFileSize || bytes.IndexByte(content, 0) >= 0 {
		return fileUnreadable, nil
	}
	if v, ok := bytes.CutSuffix(content, []byte("\r\n")); ok {
		return filePresent, v
	}
	v, _ := bytes.CutSuffix(content, []byte("\n"))
	return filePresent, v
}
