package rest

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"

	"github.com/wangzw/deepflow/internal/external"
)

const (
	rateDocs      = "https://docs.github.com/rest/overview/rate-limits-for-the-rest-api"
	secondaryDocs = "https://docs.github.com/rest/overview/rate-limits-for-the-rest-api#about-secondary-rate-limits"
)

func header(kv ...string) http.Header {
	h := http.Header{}
	for i := 0; i+1 < len(kv); i += 2 {
		h.Set(kv[i], kv[i+1])
	}
	return h
}

func quotaHeaders(remaining int, reset time.Time) http.Header {
	return header(
		"X-RateLimit-Limit", "5000",
		"X-RateLimit-Remaining", strconv.Itoa(remaining),
		"X-RateLimit-Reset", strconv.FormatInt(reset.Unix(), 10),
		"X-RateLimit-Resource", "core",
	)
}

func TestRateLimitHeaders(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	reset := now.Add(40 * time.Minute)
	clk := clocktest.New(now)
	for _, status := range []int{http.StatusOK, http.StatusNotModified} {
		r := replyOf(clk, status, quotaHeaders(4990, reset), "")
		if r.Quota == nil || r.Quota.Limit != 5000 || r.Quota.Remaining != 4990 || !r.Quota.Reset.Equal(reset) {
			t.Errorf("status %d: quota = %+v", status, r.Quota)
		}
		if r.Limited || r.TokenRejected || !r.ResumeAt.IsZero() {
			t.Errorf("status %d: reply = %+v", status, r)
		}
	}
	for name, h := range map[string]http.Header{
		"none":       {},
		"no reset":   header("X-RateLimit-Limit", "5000", "X-RateLimit-Remaining", "1"),
		"not number": header("X-RateLimit-Limit", "x", "X-RateLimit-Remaining", "1", "X-RateLimit-Reset", "1"),
	} {
		if q := quotaOf(h); q != nil {
			t.Errorf("%s: quota = %+v, want nil", name, q)
		}
	}
	if r := replyOf(clk, http.StatusUnauthorized, nil, ""); !r.TokenRejected || r.Limited {
		t.Errorf("401 reply = %+v", r)
	}
	if r := replyOf(clk, http.StatusForbidden, nil, ""); r.TokenRejected {
		t.Errorf("403 reply = %+v", r)
	}
}

func TestSecondaryRateLimit(t *testing.T) {
	tests := []struct {
		name   string
		status int
		h      http.Header
		docs   string
		want   bool
	}{
		{"429 bare", 429, nil, "", true},
		{"403 retry-after", 403, header("Retry-After", "30"), "", true},
		{"403 remaining zero", 403, header("X-RateLimit-Remaining", "0"), "", true},
		{"403 secondary docs", 403, nil, secondaryDocs, true},
		{"403 primary docs", 403, nil, rateDocs, true},
		{"403 permission", 403, header("X-RateLimit-Remaining", "4000"), "https://docs.github.com/rest/issues/comments", false},
		{"403 foreign docs", 403, nil, "https://example.com/rate-limits", false},
		{"403 bare", 403, nil, "", false},
		{"422", 422, header("Retry-After", "30"), rateDocs, false},
		{"500", 500, header("Retry-After", "30"), "", false},
	}
	for _, tc := range tests {
		if got := isLimited(tc.status, tc.h, tc.docs); got != tc.want {
			t.Errorf("%s: isLimited = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestResumeAt(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	clk := clocktest.New(now)
	date := now.Add(90 * time.Second).UTC()
	tests := []struct {
		name string
		h    http.Header
		want time.Time
	}{
		{"seconds", header("Retry-After", "30"), now.Add(30 * time.Second)},
		{"http date", header("Retry-After", date.Format(http.TimeFormat)), date},
		{"reset when exhausted", quotaHeaders(0, now.Add(time.Hour)), now.Add(time.Hour)},
		{"reset ignored with quota", quotaHeaders(7, now.Add(time.Hour)), time.Time{}},
		{"retry-after wins", func() http.Header {
			h := quotaHeaders(0, now.Add(time.Hour))
			h.Set("Retry-After", "5")
			return h
		}(), now.Add(5 * time.Second)},
		{"garbage", header("Retry-After", "soon"), time.Time{}},
		{"none", nil, time.Time{}},
	}
	for _, tc := range tests {
		got := resumeHint(tc.h, clk.Now())
		if !got.Equal(tc.want) {
			t.Errorf("%s: resumeHint = %v, want %v", tc.name, got, tc.want)
		}
	}
	r := replyOf(clk, 403, header("Retry-After", "30"), "")
	if !r.Limited || !r.ResumeAt.Equal(now.Add(30*time.Second)) {
		t.Errorf("reply = %+v", r)
	}
}

type row struct {
	name     string
	status   int
	h        http.Header
	body     string
	sentinel error
	cause    external.Cause
}

func limitedResume(t *testing.T, err error, want time.Time) {
	t.Helper()
	var rl *external.RateLimitError
	if !errors.As(err, &rl) {
		t.Fatalf("err = %v, want *RateLimitError", err)
	}
	if !rl.ResumeAt.Equal(want) {
		t.Errorf("ResumeAt = %v, want %v", rl.ResumeAt, want)
	}
}

func commonRows() []row {
	return []row{
		{"401", 401, nil, `{"message":"Bad credentials"}`, external.ErrTokenInvalid, external.CauseTokenInvalid},
		{"429", 429, nil, ``, external.ErrRateLimited, external.CauseRateLimited},
		{"403 retry-after", 403, header("Retry-After", "30"), `{"message":"slow down"}`, external.ErrRateLimited, external.CauseRateLimited},
		{"403 exhausted", 403, header("X-RateLimit-Remaining", "0", "X-RateLimit-Reset", "1900000000"), ``, external.ErrRateLimited, external.CauseRateLimited},
		{"403 docs", 403, nil, `{"message":"x","documentation_url":"` + secondaryDocs + `"}`, external.ErrRateLimited, external.CauseRateLimited},
		{"403 permission", 403, header("X-RateLimit-Remaining", "10"), `{"message":"Resource not accessible"}`, external.ErrRejected, external.CauseRejected},
		{"404", 404, nil, `{"message":"Not Found"}`, external.ErrNotFound, external.CauseNotFound},
		{"410", 410, nil, ``, external.ErrNotFound, external.CauseNotFound},
		{"422", 422, nil, `{"message":"Update is not a fast forward"}`, external.ErrRejected, external.CauseRejected},
		{"409", 409, nil, `{"message":"conflict"}`, external.ErrRejected, external.CauseRejected},
		{"400", 400, nil, `{"message":"bad"}`, external.ErrRejected, external.CauseRejected},
	}
}

func checkRows(t *testing.T, write bool, rows []row) {
	t.Helper()
	now := time.Now()
	fallback := now.Add(time.Minute)
	for _, tc := range rows {
		err := classifyReply(exchange{Write: write, Status: tc.status, Header: tc.h, Body: []byte(tc.body), Now: now, Fallback: fallback})
		if !errors.Is(err, tc.sentinel) {
			t.Errorf("%s: err = %v, want %v", tc.name, err, tc.sentinel)
			continue
		}
		if got := external.CauseOf(err); got != tc.cause {
			t.Errorf("%s: cause = %q, want %q", tc.name, got, tc.cause)
		}
		switch tc.cause {
		case external.CauseTokenInvalid:
			var te *external.TokenError
			if !errors.As(err, &te) || te.Failure != external.TokenRejected {
				t.Errorf("%s: err = %#v, want TokenRejected", tc.name, err)
			}
		case external.CauseRejected:
			var re *external.RejectedError
			if !errors.As(err, &re) || re.Text == "" {
				t.Errorf("%s: err = %#v, want *RejectedError with text", tc.name, err)
			}
		case external.CauseRateLimited:
			var rl *external.RateLimitError
			if !errors.As(err, &rl) || rl.ResumeAt.IsZero() {
				t.Errorf("%s: err = %#v, want *RateLimitError with ResumeAt", tc.name, err)
			}
		}
	}
	for _, status := range []int{200, 201, 204, 304} {
		if err := classifyReply(exchange{Write: write, Status: status}); err != nil {
			t.Errorf("status %d: err = %v", status, err)
		}
	}
}

func TestClassifyReads(t *testing.T) {
	rows := append(commonRows(),
		row{"500", 500, nil, `{"message":"oops"}`, external.ErrUnreachable, external.CauseUnreachable},
		row{"503", 503, nil, ``, external.ErrUnreachable, external.CauseUnreachable},
		row{"redirect", 302, nil, ``, external.ErrRejected, external.CauseRejected},
	)
	checkRows(t, false, rows)

	now := time.Now()
	fallback := now.Add(time.Minute)
	err := classifyReply(exchange{Status: 429, Now: now, Fallback: fallback})
	limitedResume(t, err, fallback)
	err = classifyReply(exchange{Status: 403, Header: header("Retry-After", "10"), Now: now, Fallback: fallback})
	limitedResume(t, err, now.Add(10*time.Second))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	failure := errors.New("dial tcp: no route")
	for _, written := range []bool{false, true} {
		if ferr := classifyFailure(ctx, failure, false, written, ""); !errors.Is(ferr, external.ErrUnreachable) || !errors.Is(ferr, context.Canceled) {
			t.Errorf("read written=%v: err = %v", written, ferr)
		}
	}
	err = classifyFailure(context.Background(), failure, false, true, "")
	if !errors.Is(err, external.ErrUnreachable) || errors.Is(err, context.Canceled) {
		t.Errorf("read without cancel: err = %v", err)
	}
}

func TestClassifyWrites(t *testing.T) {
	rows := append(commonRows(),
		row{"500", 500, nil, `{"message":"oops"}`, external.ErrUnknown, external.CauseUnknown},
		row{"502", 502, nil, ``, external.ErrUnknown, external.CauseUnknown},
		row{"moved", 301, nil, ``, external.ErrRejected, external.CauseRejected},
		row{"temporary redirect", 307, nil, ``, external.ErrRejected, external.CauseRejected},
	)
	checkRows(t, true, rows)

	err := classifyReply(exchange{Write: true, Status: 301})
	var re *external.RejectedError
	if !errors.As(err, &re) || !strings.Contains(re.Text, "renamed or moved") {
		t.Errorf("redirect err = %v, want the moved-repository text", err)
	}

	failure := errors.New("connection reset")
	err = classifyFailure(context.Background(), failure, true, false, "")
	if !errors.Is(err, external.ErrUnreachable) || errors.Is(err, external.ErrUnknown) {
		t.Errorf("not written: err = %v", err)
	}
	err = classifyFailure(context.Background(), failure, true, true, "")
	if !errors.Is(err, external.ErrUnknown) || errors.Is(err, external.ErrUnreachable) {
		t.Errorf("written: err = %v", err)
	}
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	err = classifyFailure(ctx, failure, true, true, "")
	if !errors.Is(err, external.ErrUnknown) || !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("deadline: err = %v", err)
	}
}

func TestClassifyRedactsToken(t *testing.T) {
	token := "opaque-token-value-0123"
	other := "ghp_" + strings.Repeat("a1B2", 9)
	message := `{"message":"bad ` + token + ` and ` + other + `"}`
	for _, write := range []bool{false, true} {
		for _, status := range []int{400, 401, 404, 422, 500} {
			err := classifyReply(exchange{Write: write, Token: token, Status: status, Body: []byte(message)})
			if err == nil {
				t.Fatalf("status %d: no error", status)
			}
			var re *external.RejectedError
			texts := []string{err.Error()}
			if errors.As(err, &re) {
				texts = append(texts, re.Text)
			}
			var te *external.TokenError
			if errors.As(err, &te) {
				texts = append(texts, te.Text)
			}
			for _, s := range texts {
				if strings.Contains(s, token) || strings.Contains(s, other) {
					t.Errorf("write=%v status %d: token in %q", write, status, s)
				}
			}
		}
	}
	err := classifyFailure(context.Background(), errors.New("Get https://x/?t="+token+": refused "+other), false, false, token)
	if strings.Contains(err.Error(), token) || strings.Contains(err.Error(), other) {
		t.Errorf("token in %q", err.Error())
	}
}

func TestClassifyTextBounded(t *testing.T) {
	long := strings.Repeat("é", 800)
	err := classifyReply(exchange{Status: 422, Body: []byte(`{"message":"` + long + `"}`)})
	var re *external.RejectedError
	if !errors.As(err, &re) {
		t.Fatalf("err = %v", err)
	}
	if len(re.Text) > maxTextBytes || len(re.Text) < maxTextBytes-1 {
		t.Errorf("len(Text) = %d", len(re.Text))
	}
	if !strings.HasSuffix(re.Text, "é") || strings.ContainsRune(re.Text, '\uFFFD') {
		t.Errorf("text cut inside a rune")
	}
	short := classifyReply(exchange{Status: 422, Body: []byte(`not json`)})
	if !errors.As(short, &re) || re.Text != "Unprocessable Entity" {
		t.Errorf("status text = %q", re.Text)
	}
}
