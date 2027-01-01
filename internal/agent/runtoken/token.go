package runtoken

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"strings"
)

const (
	prefix     = "dfr_"
	randomLen  = 32
	encodedLen = 43
	hiddenText = "[run token]"
)

// Token is a run token: "dfr_" followed by 32 random bytes in unpadded
// base64url. Its String, Format, LogValue and MarshalText forms never show the
// value; only Reveal does.
type Token string

// Issue returns a new token made from crypto/rand. The error is that of the
// random source.
func Issue() (Token, error) {
	b := make([]byte, randomLen)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("run token: reading random bytes: %w", err)
	}
	return Token(prefix + base64.RawURLEncoding.EncodeToString(b)), nil
}

// Reveal returns the token's value, for registering it as the run's
// credential.
func (t Token) Reveal() string { return string(t) }

// String returns a fixed placeholder, never the value.
func (Token) String() string { return hiddenText }

// Format writes the placeholder for every verb, so no fmt verb shows the value.
func (Token) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, hiddenText) }

// LogValue returns the placeholder, so slog never records the value.
func (Token) LogValue() slog.Value { return slog.StringValue(hiddenText) }

// MarshalText returns the placeholder, so JSON and text encoders of a value
// holding a token never write the value.
func (Token) MarshalText() ([]byte, error) { return []byte(hiddenText), nil }

// ValidShape reports whether s is "dfr_" followed by exactly 43 base64url
// characters, with no padding.
func ValidShape(s string) bool {
	rest, ok := strings.CutPrefix(s, prefix)
	if !ok || len(rest) != encodedLen {
		return false
	}
	for i := 0; i < len(rest); i++ {
		if !base64URLChar(rest[i]) {
			return false
		}
	}
	return true
}

// Digest returns the lowercase hexadecimal SHA-256 of the whole token text,
// prefix included.
func Digest(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func base64URLChar(c byte) bool {
	return c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' || c == '_'
}
