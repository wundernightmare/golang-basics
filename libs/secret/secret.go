package secret

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"strconv"
	"strings"
)

// fingerprintBytes is how much of the SHA-256 digest a rendering shows.
const fingerprintBytes = 4

// The marker a set String renders as: renderPrefix, the fingerprint in hex,
// renderSuffix.
const (
	renderPrefix = "[redacted:"
	renderSuffix = "]"
)

// ErrDecode is returned by [DecodeHook] for a value that is not text, by
// [String.UnmarshalYAML] for a node that is not a scalar, and by every input
// path for text that is itself a rendering of a String ("[redacted:1a2b3c4d]").
// It never carries the value itself.
var ErrDecode = errors.New("secret: cannot decode into secret.String")

// String is a secret whose zero value is unset. Formatting and marshaling render
// "[redacted:fingerprint]" or "" when unset; [String.Expose] returns the value.
//
// The pointer prevents fmt from printing a raw value hidden in an unexported
// field. Consequently == compares identity; use [String.Equal] or
// [String.EqualTo]. The plain value remains accessible to debuggers and
// reflection-based tools.
type String struct {
	value *string
}

// New wraps value. An empty value is the zero String.
func New(value string) String {
	if value == "" {
		return String{value: nil}
	}

	return String{value: &value}
}

// Expose returns the secret. This is the only way to it: call it where the
// value is handed to what needs it (a driver, a header), not earlier.
func (s String) Expose() string {
	if s.value == nil {
		return ""
	}

	return *s.value
}

// IsZero reports whether the secret is unset. encoding/json consults it for
// `omitzero` and go.yaml.in/yaml for `omitempty` — not the other way round:
// `json:",omitempty"` keeps an unset secret as "", and go.yaml.in/yaml v3.0.6
// panics on a tag with `omitzero`.
func (s String) IsZero() bool { return s.value == nil }

// Equal compares SHA-256 digests in constant time. Hashing still reveals each
// value's length. An unset secret matches nothing, including an empty string.
func (s String) Equal(candidate string) bool {
	if s.value == nil {
		return false
	}

	want, got := sha256.Sum256([]byte(*s.value)), sha256.Sum256([]byte(candidate))

	return subtle.ConstantTimeCompare(want[:], got[:]) == 1
}

// EqualTo reports whether the two hold the same secret, without either being
// exposed to the caller; the comparison is that of [String.Equal]. An unset
// String equals nothing, another unset one included.
func (s String) EqualTo(other String) bool { return s.Equal(other.Expose()) }

// Fingerprint returns eight lowercase hex digits of the secret's SHA-256, or
// "" when unset. The unsalted fingerprint supports comparison across processes
// but can confirm offline guesses of weak passwords.
func (s String) Fingerprint() string {
	if s.value == nil {
		return ""
	}

	digest := sha256.Sum256([]byte(*s.value))

	return hex.EncodeToString(digest[:fingerprintBytes])
}

// String implements [fmt.Stringer]: "[redacted:<fingerprint>]", or "" when
// unset.
func (s String) String() string {
	if s.value == nil {
		return ""
	}

	return renderPrefix + s.Fingerprint() + renderSuffix
}

// Format implements [fmt.Formatter], so that no verb reaches the value: %d
// or %x of a plain Stringer would print the struct underneath.
func (s String) Format(state fmt.State, verb rune) {
	text := s.String()
	if verb == 'q' {
		text = strconv.Quote(text)
	}

	_, _ = io.WriteString(state, text)
}

// LogValue implements [slog.LogValuer].
func (s String) LogValue() slog.Value { return slog.StringValue(s.String()) }

// MarshalText returns the redacted rendering for JSON and YAML. It does not
// round-trip; serialize [String.Expose] only when plain output is intentional.
func (s String) MarshalText() ([]byte, error) { return []byte(s.String()), nil }

// UnmarshalText accepts text unchanged, except an exact redacted rendering,
// which returns [ErrDecode] instead of later being used as a credential.
func (s *String) UnmarshalText(text []byte) error {
	read, err := parse(string(text))
	if err != nil {
		return err
	}

	*s = read

	return nil
}

// parse is [New] for text that arrives from outside the program: it refuses
// what [String.String] prints.
func parse(text string) (String, error) {
	digits, found := strings.CutPrefix(text, renderPrefix)
	if !found {
		return New(text), nil
	}

	digits, found = strings.CutSuffix(digits, renderSuffix)
	if !found || len(digits) != hex.EncodedLen(fingerprintBytes) {
		return New(text), nil
	}

	if _, err := hex.DecodeString(digits); err != nil {
		return New(text), nil //nolint:nilerr // not hex, so not a rendering: an ordinary value
	}

	return String{}, fmt.Errorf("%w: the value is a redacted rendering of a secret, not the secret", ErrDecode)
}

// UnmarshalYAML accepts only scalar text and rejects redacted renderings.
// Decoding directly as text prevents non-strict YAML libraries from silently
// accepting mappings as an empty struct. Library errors are discarded because
// they may quote secret document content.
func (s *String) UnmarshalYAML(unmarshal func(any) error) error {
	var text string

	if err := unmarshal(&text); err != nil {
		return fmt.Errorf("%w: not a YAML scalar", ErrDecode)
	}

	read, err := parse(text)
	if err != nil {
		return err
	}

	*s = read

	return nil
}

// DecodeHook decodes string and []byte into String with mapstructure's
// DecodeHookFuncType shape, without importing it. Other target types pass
// through unchanged; redacted renderings return [ErrDecode].
func DecodeHook(from, to reflect.Type, data any) (any, error) {
	if to != reflect.TypeFor[String]() {
		return data, nil
	}

	switch value := data.(type) {
	case String:
		return value, nil
	case string:
		return parse(value)
	case []byte:
		return parse(string(value))
	default:
		return nil, fmt.Errorf("%w: got %s", ErrDecode, from)
	}
}
