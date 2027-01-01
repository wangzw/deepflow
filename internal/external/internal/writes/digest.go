package writes

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external/forge"
)

const digestVersion = "v1"

// digest returns the hex SHA-256 of the project and the operation: a version
// tag and every field of op in a fixed order, each preceded by its length in
// bytes. Issue and check request references count by Ref alone.
func digest(project ids.ProjectID, op forge.Op) string {
	// Stored records keep their digest: a change of the fields or their order
	// needs a new digestVersion, or every existing key mismatches.
	fields := []string{
		digestVersion, string(project), string(op.Kind), string(op.Item), op.Title, op.Body,
		op.Issue.Ref, op.Parent.Ref, op.Child.Ref, string(op.Reason),
		op.Branch, op.Target, op.Head, op.Expected, op.Next, op.Request.Ref,
	}
	var b []byte
	for _, f := range fields {
		b = strconv.AppendInt(b, int64(len(f)), 10)
		b = append(b, ':')
		b = append(b, f...)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
