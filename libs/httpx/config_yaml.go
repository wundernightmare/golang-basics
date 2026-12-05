package httpx

import (
	"bytes"
	"encoding"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"reflect"
	"slices"
	"time"

	"github.com/caarlos0/env/v11"
	"go.yaml.in/yaml/v3"
)

// LoadYAML applies configuration in increasing precedence: envDefault tags,
// the optional YAML file, then set environment variables. An empty path skips
// YAML. Existing nonzero dst fields replace tag defaults.
//
// Unreadable files, unknown keys, and multiple documents are errors. Nested
// types may implement RetiredKeys() map[string]string to reject removed
// environment keys. All errors wrap [ErrConfig].
//
// Embedded library configs need no envPrefix; their keys already include a
// namespace. Explicit zero values are preserved; each Config's validation
// determines their meaning.
func LoadYAML[T any](path, prefix string, dst *T) error { return LoadYAMLFrom(path, prefix, nil, dst) }

// LoadYAMLFrom is [LoadYAML] with an explicit environment; nil uses the process environment.
func LoadYAMLFrom[T any](path, prefix string, environ map[string]string, dst *T) error {
	if err := Defaults(prefix, dst); err != nil {
		return err
	}

	if path != "" {
		data, err := os.ReadFile(path) //nolint:gosec // G304: path is operator-supplied config, not user input
		if err != nil {
			return fmt.Errorf("httpx: read yaml %q: %w", path, configError{err})
		}

		dec := yaml.NewDecoder(bytes.NewReader(data))
		dec.KnownFields(true)

		if err := dec.Decode(dst); err != nil && !errors.Is(err, io.EOF) { // an empty file is an empty config
			return fmt.Errorf("httpx: parse yaml %q: %w", path, configError{err})
		}

		if err := dec.Decode(new(yaml.Node)); !errors.Is(err, io.EOF) {
			return fmt.Errorf("httpx: parse yaml %q: %w", path, configError{errors.New("want one YAML document, found another after it")})
		}
	}

	if err := refuseRetiredKeys(prefix, environ, reflect.TypeFor[T]()); err != nil {
		return fmt.Errorf("httpx: env overlay (prefix %q): %w", prefix, configError{err})
	}

	if err := env.ParseWithOptions(dst, env.Options{Prefix: prefix, Environment: environ, DefaultValueTagName: "envDefaultDisabled"}); err != nil {
		return fmt.Errorf("httpx: env overlay (prefix %q): %w", prefix, configError{err})
	}

	return nil
}

// refuseRetiredKeys reports every environment variable that a struct of type
// typ, or one nested in it, names in RetiredKeys and that is set — to any
// value, the empty one included: the operator meant something by it.
func refuseRetiredKeys(prefix string, environ map[string]string, typ reflect.Type) error {
	var errs []error

	if typ.Implements(reflect.TypeFor[interface{ RetiredKeys() map[string]string }]()) {
		retired := reflect.Zero(typ).Interface().(interface{ RetiredKeys() map[string]string }).RetiredKeys() //nolint:forcetypeassert // Implements was checked on the line above

		for _, name := range slices.Sorted(maps.Keys(retired)) {
			key := prefix + name

			_, set := environ[key]
			if environ == nil {
				_, set = os.LookupEnv(key)
			}

			if set {
				errs = append(errs, fmt.Errorf("%s is no longer read: %s", key, retired[name]))
			}
		}
	}

	for f := range typ.Fields() {
		if f.IsExported() && f.Type.Kind() == reflect.Struct && !isScalarStruct(f.Type) {
			errs = append(errs, refuseRetiredKeys(prefix+f.Tag.Get("envPrefix"), environ, f.Type))
		}
	}

	return errors.Join(errs...)
}

// Defaults fills zero dst fields from envDefault tags without reading files or
// environment. Existing nonzero values remain the defaults used by
// --config-reference and explicit-setting detection.
func Defaults[T any](prefix string, dst *T) error {
	var defaults T
	if err := env.ParseWithOptions(&defaults, env.Options{Prefix: prefix, Environment: map[string]string{}}); err != nil {
		return fmt.Errorf("httpx: env defaults (prefix %q): %w", prefix, configError{err})
	}

	fillZero(reflect.ValueOf(dst).Elem(), reflect.ValueOf(&defaults).Elem())

	return nil
}

// fillZero copies every field of def into dst that dst has at its zero value,
// descending into nested and embedded structs.
func fillZero(dst, def reflect.Value) {
	for i := range dst.NumField() {
		f := dst.Field(i)
		if !f.CanSet() {
			continue
		}

		d := def.Field(i)
		if f.Kind() == reflect.Struct && !isScalarStruct(f.Type()) {
			fillZero(f, d)
			continue
		}

		if f.IsZero() && !d.IsZero() {
			f.Set(d)
		}
	}
}

// isScalarStruct reports whether a struct type is one configuration value
// rather than a group of them: time.Time, and anything that reads itself from
// text (libs/secret's String) — its fields are not ours to fill one by one.
func isScalarStruct(t reflect.Type) bool {
	return t == reflect.TypeFor[time.Time]() || reflect.PointerTo(t).Implements(reflect.TypeFor[encoding.TextUnmarshaler]())
}
