#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CERTS_DIR="$ROOT_DIR/certs"
CA_DIR="$CERTS_DIR/ca"
STORE_PASSWORD="changeit"

find_keytool() {
  if [[ -x "/opt/homebrew/opt/openjdk@17/bin/keytool" ]]; then
    echo "/opt/homebrew/opt/openjdk@17/bin/keytool"
    return
  fi

  if command -v keytool >/dev/null 2>&1; then
    echo "$(command -v keytool)"
    return
  fi

  echo "keytool was not found. Install a JDK or add keytool to PATH." >&2
  exit 1
}

KEYTOOL_BIN="$(find_keytool)"

generate_ca() {
  mkdir -p "$CA_DIR"

  if [[ ! -f "$CA_DIR/ca.key" || ! -f "$CA_DIR/ca.crt" ]]; then
    openssl req -new -x509 \
      -newkey rsa:4096 \
      -sha256 \
      -days 3650 \
      -nodes \
      -subj "/CN=kafka-training-ca" \
      -keyout "$CA_DIR/ca.key" \
      -out "$CA_DIR/ca.crt"
  fi
}

write_password_files() {
  local target_dir="$1"
  local prefix="$2"

  printf '%s\n' "$STORE_PASSWORD" > "$target_dir/${prefix}_keystore_creds"
  printf '%s\n' "$STORE_PASSWORD" > "$target_dir/${prefix}_key_creds"
  printf '%s\n' "$STORE_PASSWORD" > "$target_dir/${prefix}_truststore_creds"
}

generate_broker() {
  local name="$1"
  local target_dir="$CERTS_DIR/brokers/$name"
  local extfile="$target_dir/$name.ext"

  mkdir -p "$target_dir"

  cat > "$extfile" <<EOF
authorityKeyIdentifier=keyid,issuer
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth,clientAuth
subjectAltName=DNS:${name},DNS:localhost,IP:127.0.0.1
EOF

  openssl req -new \
    -newkey rsa:4096 \
    -nodes \
    -subj "/CN=${name}" \
    -keyout "$target_dir/$name.key" \
    -out "$target_dir/$name.csr"

  openssl x509 -req \
    -days 3650 \
    -sha256 \
    -in "$target_dir/$name.csr" \
    -CA "$CA_DIR/ca.crt" \
    -CAkey "$CA_DIR/ca.key" \
    -CAcreateserial \
    -out "$target_dir/$name.crt" \
    -extfile "$extfile"

  openssl pkcs12 -export \
    -name "$name" \
    -in "$target_dir/$name.crt" \
    -inkey "$target_dir/$name.key" \
    -certfile "$CA_DIR/ca.crt" \
    -out "$target_dir/$name.keystore.p12" \
    -passout "pass:$STORE_PASSWORD"

  rm -f "$target_dir/$name.truststore.p12"
  "$KEYTOOL_BIN" -importcert \
    -alias CARoot \
    -file "$CA_DIR/ca.crt" \
    -keystore "$target_dir/$name.truststore.p12" \
    -storetype PKCS12 \
    -storepass "$STORE_PASSWORD" \
    -noprompt

  write_password_files "$target_dir" "$name"
}

generate_client() {
  local name="$1"
  local target_dir="$CERTS_DIR/clients/$name"
  local extfile="$target_dir/$name.ext"

  mkdir -p "$target_dir"

  cat > "$extfile" <<EOF
authorityKeyIdentifier=keyid,issuer
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=clientAuth
EOF

  openssl req -new \
    -newkey rsa:4096 \
    -nodes \
    -subj "/CN=${name}" \
    -keyout "$target_dir/$name.key" \
    -out "$target_dir/$name.csr"

  openssl x509 -req \
    -days 3650 \
    -sha256 \
    -in "$target_dir/$name.csr" \
    -CA "$CA_DIR/ca.crt" \
    -CAkey "$CA_DIR/ca.key" \
    -CAcreateserial \
    -out "$target_dir/$name.crt" \
    -extfile "$extfile"

  openssl pkcs12 -export \
    -name "$name" \
    -in "$target_dir/$name.crt" \
    -inkey "$target_dir/$name.key" \
    -certfile "$CA_DIR/ca.crt" \
    -out "$target_dir/$name.keystore.p12" \
    -passout "pass:$STORE_PASSWORD"

  rm -f "$target_dir/$name.truststore.p12"
  "$KEYTOOL_BIN" -importcert \
    -alias CARoot \
    -file "$CA_DIR/ca.crt" \
    -keystore "$target_dir/$name.truststore.p12" \
    -storetype PKCS12 \
    -storepass "$STORE_PASSWORD" \
    -noprompt

  write_password_files "$target_dir" "$name"
}

main() {
  rm -rf "$CERTS_DIR/brokers" "$CERTS_DIR/clients"
  mkdir -p "$CERTS_DIR/brokers" "$CERTS_DIR/clients"

  generate_ca

  generate_broker "kafka-1"
  generate_broker "kafka-2"
  generate_broker "kafka-3"

  generate_client "admin"
  generate_client "producer-app"
  generate_client "consumer-app"

  printf 'Certificates generated under %s\n' "$CERTS_DIR"
}

main "$@"
