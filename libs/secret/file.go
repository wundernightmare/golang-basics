package secret

import (
	"bytes"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"strings"
)

// ErrEmptyFile is returned by [ReadFile] for a file with no value in it.
var ErrEmptyFile = errors.New("is empty")

// ErrNoCertificate is returned by [CertPool] for a file with no PEM
// certificate in it.
var ErrNoCertificate = errors.New("holds no PEM certificate")

// ErrMalformedBundle is returned by [CertPool] for a file in which a PEM
// block is damaged: cut short, not base64, or a CERTIFICATE that does not
// parse.
var ErrMalformedBundle = errors.New("holds a malformed PEM block")

// ReadFile reads a mounted secret: the whole file, without the trailing line
// break an editor or `echo` leaves. A file that cannot be read or holds
// nothing is an error — a secret that silently became "" would surface later
// as a confusing authentication failure. The error names the path, never the
// content.
func ReadFile(path string) (String, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // G304: the path is operator-supplied configuration, not user input
	if err != nil {
		return String{}, err // unwrapped: an *os.PathError already says "open <path>: <cause>"; the caller adds the key
	}

	value := strings.TrimRight(string(raw), "\r\n")
	if value == "" {
		return String{}, fmt.Errorf("%s %w", path, ErrEmptyFile)
	}

	return New(value), nil
}

// CertPool reads a PEM CA bundle. The pool contains only its certificates;
// system roots are used only when no file is configured.
//
// Any damaged block returns [ErrMalformedBundle], preventing partial trust
// during CA rotation. Non-certificate content is ignored; no certificates
// returns [ErrNoCertificate]. Self-signed leaf certificates may be pinned.
func CertPool(path string) (*x509.CertPool, error) {
	rest, err := os.ReadFile(path) //nolint:gosec // G304: the path is operator-supplied configuration, not user input
	if err != nil {
		return nil, err // unwrapped, as in ReadFile: the *os.PathError names the path, the caller adds the key
	}

	// pem.Decode skips a block it cannot decode and goes on to the next
	// (TestCertPool_RefusesABundleWithADamagedBlock), so a damaged one shows
	// only as a BEGIN line that produced no block.
	opened := bytes.Count(append([]byte("\n"), rest...), []byte("\n-----BEGIN "))
	pool, decoded, found := x509.NewCertPool(), 0, false

	for {
		var block *pem.Block

		if block, rest = pem.Decode(rest); block == nil {
			break
		}

		decoded++

		if block.Type != "CERTIFICATE" {
			continue
		}

		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("%s %w: %w", path, ErrMalformedBundle, err)
		}

		pool.AddCert(cert)

		found = true
	}

	if decoded != opened {
		return nil, fmt.Errorf("%s %w", path, ErrMalformedBundle)
	}

	if !found {
		return nil, fmt.Errorf("%s %w", path, ErrNoCertificate)
	}

	return pool, nil
}
