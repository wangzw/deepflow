package intake

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
)

const (
	runKeyPrefix   = "intake:"
	messageIDStart = "user-"
)

var (
	errBadRunKey    = errors.New("intake: malformed run key")
	errBadMessageID = errors.New("intake: malformed message identifier")
)

// runKey is the key of the n-th attempt (from 1) to start or resume the
// session of conv.
func runKey(conv ids.ConversationID, n int) (ids.IdempotencyKey, error) {
	if n < 1 {
		return "", fmt.Errorf("%w: attempt %d", errBadRunKey, n)
	}
	return ids.ParseKey(runKeyPrefix + string(conv) + ":" + strconv.Itoa(n))
}

// parseRunKey returns the conversation and attempt number a run key names.
func parseRunKey(key ids.IdempotencyKey) (ids.ConversationID, int, error) {
	rest, ok := strings.CutPrefix(string(key), runKeyPrefix)
	if !ok {
		return "", 0, fmt.Errorf("%w: %q", errBadRunKey, key)
	}
	i := strings.LastIndexByte(rest, ':')
	if i <= 0 {
		return "", 0, fmt.Errorf("%w: %q", errBadRunKey, key)
	}
	n, err := strconv.Atoi(rest[i+1:])
	if err != nil || n < 1 || strconv.Itoa(n) != rest[i+1:] {
		return "", 0, fmt.Errorf("%w: %q", errBadRunKey, key)
	}
	return ids.ConversationID(rest[:i]), n, nil
}

// messageID is the identifier of user words in messages handed to a run.
func messageID(no EntryNo) string {
	return messageIDStart + strconv.FormatInt(int64(no), 10)
}

// parseMessageID returns the entry number a message identifier names.
func parseMessageID(id string) (EntryNo, error) {
	digits, ok := strings.CutPrefix(id, messageIDStart)
	if !ok {
		return 0, fmt.Errorf("%w: %q", errBadMessageID, id)
	}
	n, err := strconv.ParseInt(digits, 10, 64)
	if err != nil || n < 1 || strconv.FormatInt(n, 10) != digits {
		return 0, fmt.Errorf("%w: %q", errBadMessageID, id)
	}
	return EntryNo(n), nil
}
