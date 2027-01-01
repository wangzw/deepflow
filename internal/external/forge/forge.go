// Package forge is the interface a code hosting platform implementation
// (forge) offers to external's core, with the token source and the request
// gate the implementations share.
package forge

import (
	"context"
	"regexp"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
)

// Forge is one code hosting platform. An implementation gets its token from
// a TokenSource and admits every request through a Gate, both given at
// construction.
type Forge interface {
	Reader
	Writer

	// URL is the canonical forge URL, as external.Forge.URL.
	URL() string
	// CLI is the forge's command-line tool.
	CLI() external.ForgeCLI
	// Guide is the role-prompt paragraph on reading the forge. A nil repo
	// asks for the forge-level paragraph.
	Guide(repo *RepoInfo) string

	// Recognize reports whether a remote URL (HTTPS, ssh:// or scp-like)
	// belongs to this forge. The returned Repo holds no user information.
	Recognize(remote string) (Repo, bool)
	// BranchURL is the web link of a branch, each "/"-separated segment
	// escaped as a URL path segment. It never reads the forge.
	BranchURL(repo Repo, branch string) string
	// ReadRepo reads the repository's identity and default branch.
	ReadRepo(ctx context.Context, repo Repo) (RepoInfo, error)

	// TokenCommand is the host command that prints the token.
	TokenCommand() Command
	// ValidToken reports whether s has the form of a token of this forge.
	ValidToken(s string) bool
	// TokenUsername is the user name for HTTPS access with the token.
	TokenUsername() string
	// TokenPatterns match tokens, for removing them from texts and for log
	// redaction.
	TokenPatterns() []*regexp.Regexp
}

// Repo identifies a repository on a forge.
type Repo struct {
	// Path is the forge's repository path, for GitHub owner/name.
	Path string
}

// RepoInfo is what the forge says about a repository.
type RepoInfo struct {
	// ID is the forge's repository id, opaque.
	ID string
	// Path is the repository path.
	Path string
	// DefaultBranch is the repository's default branch.
	DefaultBranch string
}

// Command is a host command. Args[0] is looked up in PATH. Unset and Set are
// applied to the service's environment.
type Command struct {
	Args  []string
	Unset []string
	Set   map[string]string
}

// Reader reads a forge.
type Reader interface {
	// ListIssues lists the repository's issues, pull requests excluded,
	// ordered by update time ascending, updated at or after q.Since, page
	// q.Page (from 1) of the forge's page size.
	ListIssues(ctx context.Context, repo Repo, q ListQuery) (IssuePage, error)
	// ListComments lists the repository's issue comments with the ordering,
	// selection and paging of ListIssues.
	ListComments(ctx context.Context, repo Repo, q ListQuery) (CommentPage, error)

	// Head reads the head of a branch.
	Head(ctx context.Context, repo Repo, branch string) (external.BranchHead, error)
	// Contains reports whether the branch contains the commit.
	Contains(ctx context.Context, repo Repo, branch, commit string) (bool, error)

	// BranchConclusion judges the checks of a branch at head.
	BranchConclusion(ctx context.Context, repo Repo, branch, head string) (external.Conclusion, error)
	// SegmentConclusion judges the check request of a segment at head
	// against target.
	SegmentConclusion(ctx context.Context, repo Repo, req external.CheckRequestRef, head, target string) (SegmentResult, error)
	// Capacity reads the forge's check capacity.
	Capacity(ctx context.Context, repo Repo) (external.Capacity, error)
}

// ListQuery selects a page of a repository-level list.
type ListQuery struct {
	// Since selects entries updated at or after it.
	Since time.Time
	// Page is the page number, from 1.
	Page int
	// Fresh sends no conditional request and uses no cached reply.
	Fresh bool
}

// IssuePage is one page of issues.
type IssuePage struct {
	Issues []Issue
	// Full is true when the page holds the forge's whole page size, so a
	// next page may exist.
	Full bool
	// NotModified is true when a conditional request found nothing changed;
	// Issues and Full are then those of the page the forge answered before.
	NotModified bool
	// Latest is the latest update time of the entries on the forge's page,
	// those left out of Issues included; zero for an empty page.
	Latest time.Time
}

// Issue is an issue as listed.
type Issue struct {
	Ref external.IssueRef
	// Item is the item named by the issue's marker, empty when there is none.
	Item        ids.ItemID
	Open        bool
	CloseReason external.CloseReason
	Created     time.Time
	Updated     time.Time
}

// CommentPage is one page of comments.
type CommentPage struct {
	Comments []Comment
	// Full is true when the page holds the forge's whole page size.
	Full bool
	// NotModified is true when a conditional request found nothing changed;
	// Comments and Full are then those of the page the forge answered before.
	NotModified bool
	// Latest is the latest update time of the entries on the forge's page,
	// those left out of Comments included; zero for an empty page.
	Latest time.Time
}

// Comment is a comment as listed.
type Comment struct {
	external.Comment
	// Issue is the issue the comment belongs to.
	Issue   external.IssueRef
	Updated time.Time
}

// SegmentResult is the conclusion of a segment's check request and whether
// the request is still open.
type SegmentResult struct {
	external.Conclusion
	RequestOpen bool
}
