package store

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/wangzw/deepflow/internal/external"
)

// ChangeContent is the content column of external_changes: the fields of a
// change that depend on its kind, as JSON. Encode and DecodeChangeContent are
// the only definition of the encoding.
type ChangeContent struct {
	Issue        *IssueContent         `json:"issue,omitempty"`
	Comment      *CommentContent       `json:"comment,omitempty"`
	CloseReason  external.CloseReason  `json:"close_reason,omitempty"`
	Branch       string                `json:"branch,omitempty"`
	OldHead      string                `json:"old_head,omitempty"`
	NewHead      string                `json:"new_head,omitempty"`
	BranchGone   bool                  `json:"branch_gone,omitempty"`
	TokenFailure external.TokenFailure `json:"token_failure,omitempty"`
}

// IssueContent is the issue a change is about.
type IssueContent struct {
	Ref string `json:"ref"`
	URL string `json:"url"`
}

// CommentContent is the comment a change is about.
type CommentContent struct {
	ID     string    `json:"id"`
	URL    string    `json:"url"`
	Author string    `json:"author"`
	At     time.Time `json:"at"`
}

// Encode returns the JSON text of c, "{}" when no field is set.
func (c ChangeContent) Encode() (string, error) {
	b, err := json.Marshal(c)
	if err != nil {
		return "", fmt.Errorf("external store: encode change content: %w", err)
	}
	return string(b), nil
}

// DecodeChangeContent parses the text Encode wrote.
func DecodeChangeContent(s string) (ChangeContent, error) {
	var c ChangeContent
	if err := json.Unmarshal([]byte(s), &c); err != nil {
		return ChangeContent{}, fmt.Errorf("external store: decode change content: %w", err)
	}
	return c, nil
}

func contentOf(c external.Change) ChangeContent {
	content := ChangeContent{
		CloseReason:  c.CloseReason,
		Branch:       c.Branch,
		OldHead:      c.OldHead,
		NewHead:      c.NewHead,
		BranchGone:   c.BranchGone,
		TokenFailure: c.TokenFailure,
	}
	if c.Issue != (external.IssueRef{}) {
		content.Issue = &IssueContent{Ref: c.Issue.Ref, URL: c.Issue.URL}
	}
	if c.Comment != nil {
		content.Comment = &CommentContent{ID: c.Comment.ID, URL: c.Comment.URL, Author: c.Comment.Author, At: c.Comment.At.UTC()}
	}
	return content
}
