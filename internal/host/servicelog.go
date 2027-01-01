package host

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/vislake/speed/pkg/tenant"
)

const (
	serviceLogDirName      = "logs"
	serviceLogBase         = "deepflow"
	serviceLogExt          = ".log"
	serviceLogStamp        = "20060102-150405"
	serviceLogScanLimit    = 32 << 20
	serviceLogKeySpan      = 4096
	serviceLogKeyBytes     = 16
	serviceLogPositionMax  = 64
	serviceLogListAttempts = 8
	serviceLogBufferSize   = 64 << 10
)

var (
	// ErrInvalidPosition reports a LogRequest.From that is malformed, not at a
	// record boundary, or past the end of its file.
	ErrInvalidPosition = errors.New("host: invalid service log position")
	// ErrInvalidLogRequest reports a LogRequest whose Limit is not positive or
	// whose Since is after its Until.
	ErrInvalidLogRequest = errors.New("host: invalid service log request")
)

var serviceLogTenantKey = []byte(`"tenant_id"`)

// ServiceLogFile returns the path of the service log's active file,
// <dataDir>/logs/deepflow.log.
func ServiceLogFile(dataDir string) string {
	return filepath.Join(dataDir, serviceLogDirName, serviceLogBase+serviceLogExt)
}

// PrepareServiceLog creates the absolute directory dataDir and its logs
// directory with mode 0700 where they are missing, leaves existing directories
// as they are and returns ServiceLogFile(dataDir). A logs path that is not a
// directory is an error naming it. It writes nothing else.
func PrepareServiceLog(dataDir string) (string, error) {
	if !filepath.IsAbs(dataDir) {
		return "", fmt.Errorf("host: data directory %q is not an absolute path", dataDir)
	}
	if err := os.MkdirAll(filepath.Join(dataDir, serviceLogDirName), 0o700); err != nil {
		return "", fmt.Errorf("host: creating the service log directory: %w", err)
	}
	return ServiceLogFile(dataDir), nil
}

// LogRequest asks ServiceLog.Read for one page. The filters combine with AND;
// a record without a parsable time or module does not match a filter on it.
type LogRequest struct {
	// From is a position an earlier page returned; empty is the oldest retained record.
	From string
	// Limit is the most bytes of record data the page returns; it must be positive.
	Limit int
	// Since (inclusive) and Until (exclusive) bound the record's time; zero is open.
	Since, Until time.Time
	// Module, when not empty, is the exact value of the record's module field.
	Module string
	// Contains, when not empty, is text the raw record line must contain.
	Contains string
}

// LogPage is one page of the service log.
type LogPage struct {
	// Items holds a gap item when there is one, then the matching records in write order.
	Items []LogItem
	// Next is the position after the last record scanned, matching or not, to
	// pass as From; empty is the oldest retained record.
	Next string
	// AtEnd reports that the scan reached the end of the active file.
	AtEnd bool
}

// LogItem is a record of the service log or a gap.
type LogItem struct {
	// Position is where the record starts; empty on a gap.
	Position string
	// Record is the record line without its newline, cut to LogRequest.Limit when Truncated.
	Record []byte
	// Truncated reports a record longer than LogRequest.Limit, alone on its page.
	Truncated bool
	// Gap reports that the file of LogRequest.From is gone with the records
	// after it; the page goes on at the oldest retained record.
	Gap bool
}

// ServiceLog reads the service log: the active file ServiceLogFile names and
// the archives speed renames it to beside it, deepflow-<stamp>[-<n>].log;
// other names are ignored and no file outside the log directory is opened.
// It is safe for concurrent use while speed writes, rotates and prunes.
//
// Files are read in write order: archives by modification time, equal times
// by the stamp and then the number n in their names, then the active file.
// An archive copied without keeping its modification time is outside this
// order.
//
// One Read scans at most 32 MiB of records, matching or not; a single record
// longer than that is passed over, since its tenant cannot be checked.
//
// A position, opaque to callers, is "<key>.<offset>": key is the hexadecimal
// first 16 bytes of the SHA-256 digest of the file's first line (its first
// 4096 bytes when longer), offset the decimal byte offset of a record start.
// The key names the file by content, so a position outlives the rename of the
// active file into an archive.
type ServiceLog struct {
	dir       string
	scanLimit int64
}

// NewServiceLog returns the reader of the service log under dataDir.
func NewServiceLog(dataDir string) *ServiceLog {
	return &ServiceLog{dir: filepath.Join(dataDir, serviceLogDirName), scanLimit: serviceLogScanLimit}
}

// Read returns the page of req. ctx must carry a tenant: records whose
// tenant_id names another tenant are skipped, records without one are
// returned. A line whose tenant cannot be confirmed is skipped without a
// marker: one that contains "tenant_id" and does not parse as JSON, and one
// longer than 32 MiB. A missing log is an empty page with AtEnd true and Next
// empty.
// Errors are ErrInvalidLogRequest, ErrInvalidPosition, an error wrapping
// tenant.ErrNoTenantInContext, or a file system failure naming its file.
func (l *ServiceLog) Read(ctx context.Context, req LogRequest) (LogPage, error) {
	if req.Limit <= 0 {
		return LogPage{}, fmt.Errorf("%w: limit %d is not positive", ErrInvalidLogRequest, req.Limit)
	}
	if !req.Since.IsZero() && !req.Until.IsZero() && req.Since.After(req.Until) {
		return LogPage{}, fmt.Errorf("%w: since is after until", ErrInvalidLogRequest)
	}
	id, ok := tenant.FromContext(ctx)
	if !ok {
		return LogPage{}, fmt.Errorf("host: reading the service log: %w", tenant.ErrNoTenantInContext)
	}
	from, err := parseServiceLogPosition(req.From)
	if err != nil {
		return LogPage{}, err
	}
	files, err := l.open()
	if err != nil {
		return LogPage{}, err
	}
	defer closeServiceLogFiles(files)

	s := &serviceLogScan{
		req: req, tenant: string(id), contains: []byte(req.Contains),
		budget: l.scanLimit, hold: l.scanLimit + 1, room: req.Limit,
	}
	first, offset := 0, int64(0)
	if req.From != "" {
		first = slices.IndexFunc(files, func(f serviceLogFile) bool { return f.key == from.key })
		if first < 0 {
			first = 0
			s.page.Items = append(s.page.Items, LogItem{Gap: true})
		} else {
			if err := files[first].check(from.offset); err != nil {
				return LogPage{}, err
			}
			offset, s.next = from.offset, from
		}
	}
	s.page.AtEnd = true
	for i := first; i < len(files); i++ {
		if i > first {
			offset = 0
			if files[i].key != "" {
				s.next = serviceLogPosition{key: files[i].key}
			}
		}
		stopped, err := s.file(&files[i], offset)
		if err != nil {
			return LogPage{}, err
		}
		if stopped {
			s.page.AtEnd = false
			break
		}
	}
	s.page.Next = s.next.String()
	return s.page, nil
}

// serviceLogFile is one file of the service log, opened and measured once per
// Read; reads never go past size.
type serviceLogFile struct {
	name   string
	f      *os.File
	size   int64
	mod    time.Time
	active bool
	stamp  time.Time
	seq    int
	// key is empty while the file holds no complete first line.
	key string
}

// open opens the files of the log directory in write order. The directory is
// listed again after the opens and must not have changed, so that a rotation
// between the listing and an open cannot drop the renamed file from the set.
func (l *ServiceLog) open() ([]serviceLogFile, error) {
	root, err := os.OpenRoot(l.dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("host: opening service log directory: %w", baseNameError(err))
	}
	defer func() { _ = root.Close() }()
	for range serviceLogListAttempts {
		names, err := l.list(root)
		if err != nil {
			return nil, err
		}
		files, err := l.openAll(root, names)
		if err != nil {
			return nil, err
		}
		again, err := l.list(root)
		if err == nil && files != nil && slices.Equal(names, again) {
			slices.SortFunc(files, func(a, b serviceLogFile) int {
				if a.active != b.active {
					if a.active {
						return 1
					}
					return -1
				}
				return cmp.Or(a.mod.Compare(b.mod), a.stamp.Compare(b.stamp), cmp.Compare(a.seq, b.seq),
					strings.Compare(a.name, b.name))
			})
			return files, nil
		}
		closeServiceLogFiles(files)
		if err != nil {
			return nil, err
		}
	}
	return nil, errors.New("host: service log directory kept changing while it was listed")
}

// list returns the sorted names of the regular files in the log directory
// that are the active file or an archive.
func (l *ServiceLog) list(root *os.Root) ([]string, error) {
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return nil, fmt.Errorf("host: listing service log directory: %w", baseNameError(err))
	}
	var names []string
	for _, entry := range entries {
		if _, ok := parseServiceLogName(entry.Name()); ok && entry.Type().IsRegular() {
			names = append(names, entry.Name())
		}
	}
	return names, nil
}

// openAll opens the named files and reads their content keys; it returns nil
// files when one of them is gone.
func (l *ServiceLog) openAll(root *os.Root, names []string) ([]serviceLogFile, error) {
	files := make([]serviceLogFile, 0, len(names))
	for _, name := range names {
		file, _ := parseServiceLogName(name)
		file.name = name
		f, err := root.Open(name)
		if errors.Is(err, fs.ErrNotExist) {
			closeServiceLogFiles(files)
			return nil, nil
		}
		if err == nil {
			file.f = f
			err = file.measure()
		}
		if err != nil {
			closeServiceLogFiles(append(files, file))
			return nil, fmt.Errorf("host: opening service log file %s: %w", name, baseNameError(err))
		}
		files = append(files, file)
	}
	return files, nil
}

// measure reads the size, modification time and content key of the open file.
func (f *serviceLogFile) measure() error {
	info, err := f.f.Stat()
	if err != nil {
		return err
	}
	f.size, f.mod = info.Size(), info.ModTime()
	head := make([]byte, min(f.size, serviceLogKeySpan))
	if _, err := f.f.ReadAt(head, 0); err != nil {
		return err
	}
	if end := bytes.IndexByte(head, '\n'); end >= 0 {
		head = head[:end+1]
	} else if len(head) < serviceLogKeySpan {
		return nil
	}
	sum := sha256.Sum256(head)
	f.key = hex.EncodeToString(sum[:serviceLogKeyBytes])
	return nil
}

// check refuses an offset past the end of the file or off a record boundary.
func (f *serviceLogFile) check(offset int64) error {
	if offset > f.size {
		return fmt.Errorf("%w: offset %d is past the end of %s", ErrInvalidPosition, offset, f.name)
	}
	if offset == 0 {
		return nil
	}
	var before [1]byte
	if _, err := f.f.ReadAt(before[:], offset-1); err != nil {
		return fmt.Errorf("host: reading service log file %s: %w", f.name, baseNameError(err))
	}
	if before[0] != '\n' {
		return fmt.Errorf("%w: offset %d is not at a record boundary of %s", ErrInvalidPosition, offset, f.name)
	}
	return nil
}

func closeServiceLogFiles(files []serviceLogFile) {
	for _, file := range files {
		if file.f != nil {
			_ = file.f.Close()
		}
	}
}

// parseServiceLogName reports whether name is the active file or an archive,
// and for an archive the stamp and number in its name.
func parseServiceLogName(name string) (serviceLogFile, bool) {
	if name == serviceLogBase+serviceLogExt {
		return serviceLogFile{active: true}, true
	}
	middle, prefixed := strings.CutPrefix(name, serviceLogBase+"-")
	middle, suffixed := strings.CutSuffix(middle, serviceLogExt)
	parts := strings.Split(middle, "-")
	if !prefixed || !suffixed || len(parts) != 2 && len(parts) != 3 {
		return serviceLogFile{}, false
	}
	stamp, err := time.Parse(serviceLogStamp, parts[0]+"-"+parts[1])
	seq := 0
	if err == nil && len(parts) == 3 {
		seq, err = strconv.Atoi(parts[2])
	}
	return serviceLogFile{stamp: stamp, seq: seq}, err == nil && seq >= 0
}

type serviceLogPosition struct {
	key    string
	offset int64
}

func (p serviceLogPosition) String() string {
	if p.key == "" {
		return ""
	}
	return p.key + "." + strconv.FormatInt(p.offset, 10)
}

// parseServiceLogPosition parses a position String returned; the empty text is
// the zero position.
func parseServiceLogPosition(text string) (serviceLogPosition, error) {
	if text == "" {
		return serviceLogPosition{}, nil
	}
	if len(text) > serviceLogPositionMax {
		return serviceLogPosition{}, fmt.Errorf("%w: longer than %d bytes", ErrInvalidPosition, serviceLogPositionMax)
	}
	key, offsetText, found := strings.Cut(text, ".")
	offset, offsetErr := strconv.ParseInt(offsetText, 10, 64)
	raw, keyErr := hex.DecodeString(key)
	p := serviceLogPosition{key: hex.EncodeToString(raw), offset: offset}
	if !found || offsetErr != nil || keyErr != nil || len(raw) != serviceLogKeyBytes || offset < 0 || p.String() != text {
		return serviceLogPosition{}, fmt.Errorf("%w: %q is malformed", ErrInvalidPosition, text)
	}
	return p, nil
}

// serviceLogScan is the state of one Read across the files it scans.
type serviceLogScan struct {
	req      LogRequest
	tenant   string
	contains []byte
	// budget is the bytes still to scan; the first record is scanned whatever its length.
	budget  int64
	scanned bool
	// hold is the most bytes of one line kept in memory.
	hold int64
	// room is the bytes of record data the page still takes; -1 after a truncated record.
	room    int
	records int
	page    LogPage
	next    serviceLogPosition
	buf     []byte
}

// file scans f from offset to the end of its complete lines. It reports
// whether the page stopped before that end.
func (s *serviceLogScan) file(f *serviceLogFile, offset int64) (bool, error) {
	br := bufio.NewReaderSize(io.NewSectionReader(f.f, offset, f.size-offset), serviceLogBufferSize)
	for {
		line, span, cut, complete, err := s.line(br)
		if err != nil {
			return false, fmt.Errorf("host: reading service log file %s: %w", f.name, baseNameError(err))
		}
		if !complete {
			return false, nil
		}
		if s.scanned && span > s.budget {
			return true, nil
		}
		if !cut && s.matches(line) {
			if s.records > 0 && len(line) > s.room {
				return true, nil
			}
			item := LogItem{Position: serviceLogPosition{key: f.key, offset: offset}.String()}
			if len(line) > s.req.Limit {
				item.Record, item.Truncated, s.room = bytes.Clone(line[:s.req.Limit]), true, -1
			} else {
				item.Record, s.room = bytes.Clone(line), s.room-len(line)
			}
			s.page.Items = append(s.page.Items, item)
			s.records++
		}
		offset += span
		s.budget -= span
		s.scanned = true
		s.next = serviceLogPosition{key: f.key, offset: offset}
	}
}

// line reads the next line of br, keeping at most s.hold bytes of it. It
// returns the line without its newline, the bytes it spans with the newline,
// whether it was longer than s.hold and whether it ends with a newline.
func (s *serviceLogScan) line(br *bufio.Reader) ([]byte, int64, bool, bool, error) {
	s.buf = s.buf[:0]
	span, cut := int64(0), false
	for {
		chunk, err := br.ReadSlice('\n')
		span += int64(len(chunk))
		if keep := s.hold - int64(len(s.buf)); int64(len(chunk)) > keep {
			s.buf, cut = append(s.buf, chunk[:keep]...), true
		} else {
			s.buf = append(s.buf, chunk...)
		}
		switch {
		case err == nil:
			return bytes.TrimSuffix(s.buf, []byte{'\n'}), span, cut, true, nil
		case errors.Is(err, io.EOF):
			return s.buf, span, cut, false, nil
		case !errors.Is(err, bufio.ErrBufferFull):
			return nil, 0, false, false, err
		}
	}
}

// matches applies the filters and the tenant check to line, parsing it only
// when a field filter or a tenant_id needs it. A line that mentions tenant_id
// but does not parse is skipped, since its tenant cannot be told.
func (s *serviceLogScan) matches(line []byte) bool {
	if len(s.contains) > 0 && !bytes.Contains(line, s.contains) {
		return false
	}
	timed := !s.req.Since.IsZero() || !s.req.Until.IsZero()
	if !timed && s.req.Module == "" && !bytes.Contains(line, serviceLogTenantKey) {
		return true
	}
	var rec struct {
		Time     string `json:"time"`
		Module   string `json:"module"`
		TenantID string `json:"tenant_id"`
	}
	if json.Unmarshal(line, &rec) != nil || rec.TenantID != "" && rec.TenantID != s.tenant ||
		s.req.Module != "" && rec.Module != s.req.Module {
		return false
	}
	if !timed {
		return true
	}
	at, err := time.Parse(time.RFC3339Nano, rec.Time)
	return err == nil && (s.req.Since.IsZero() || !at.Before(s.req.Since)) && (s.req.Until.IsZero() || at.Before(s.req.Until))
}

// baseNameError returns err with the path of a file system error cut to its
// base name, so that the data directory does not reach the reader of the error.
// The cause stays reachable through errors.Is and errors.As.
func baseNameError(err error) error {
	var pathErr *fs.PathError
	if errors.As(err, &pathErr) {
		return &fs.PathError{Op: pathErr.Op, Path: filepath.Base(pathErr.Path), Err: pathErr.Err}
	}
	return err
}
