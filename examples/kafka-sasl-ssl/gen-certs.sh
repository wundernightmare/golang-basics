#!/usr/bin/env bash
# Generates a private CA, broker and client certificates, and app.password in
# the gitignored certs directory. Broker SANs are localhost and redpanda.
# Re-running preserves the CA and reissues leaves. Production should use its
# platform CA and provide only the required trust bundle to applications.
set -euo pipefail

dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/certs"
mkdir -p "$dir"
cd "$dir"

if [ ! -f ca.key ]; then
  openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days 3650 \
    -keyout ca.key -out ca.crt -subj "/CN=kafka-sasl-ssl-example-ca" 2>/dev/null
fi

# issue <name> <subjectAltName> <extendedKeyUsage>
issue() {
  openssl req -newkey rsa:2048 -nodes -sha256 -keyout "$1.key" -out "$1.csr" -subj "/CN=$1" 2>/dev/null
  openssl x509 -req -sha256 -days 825 -in "$1.csr" -CA ca.crt -CAkey ca.key -CAcreateserial \
    -out "$1.crt" -extfile <(printf 'subjectAltName=%s\nextendedKeyUsage=%s\n' "$2" "$3") 2>/dev/null
  rm -f "$1.csr"
}
issue broker "DNS:localhost,DNS:redpanda,IP:127.0.0.1" serverAuth
issue client "DNS:app" clientAuth
printf %s app-secret > app.password

# The broker runs as another user inside its container. Example certificates
# only: a real key is never world-readable.
chmod 0644 ./*.crt ./*.key ./app.password
echo "certificates in $dir"
