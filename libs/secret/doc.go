// Package secret prevents accidental disclosure of configuration secrets.
// [String] renders as "[redacted:fingerprint]" through fmt, slog, JSON, YAML,
// and text marshaling. [String.Expose] is the only access to the plain value.
//
// Decoding supports encoding.TextUnmarshaler integrations and [DecodeHook] for
// mapstructure. Rendered placeholders are rejected with [ErrDecode]. YAML means
// go.yaml.in/yaml/v3; quote secrets when using other YAML libraries because
// their scalar conversion may alter the text. [ReadFile] and [CertPool] read
// mounted secrets and CA bundles.
package secret
