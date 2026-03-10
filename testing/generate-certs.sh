#!/usr/bin/env bash

set -euo pipefail

BASE_DIR="$(cd "$(dirname "$0")" && pwd)"
CERT_DIR="${BASE_DIR}/certs"
PASSWORD="changeit"

rm -rf "${CERT_DIR}"
mkdir -p "${CERT_DIR}/ca" "${CERT_DIR}/bootstrap"

openssl req -new -x509 -nodes \
  -newkey rsa:4096 \
  -days 3650 \
  -subj "/CN=local-kafka-ca" \
  -keyout "${CERT_DIR}/ca/ca-key.pem" \
  -out "${CERT_DIR}/ca/ca.pem"

cat > "${CERT_DIR}/broker-openssl.cnf" <<'EOF'
[ req ]
prompt = no
distinguished_name = dn
req_extensions = req_ext

[ dn ]
CN = broker

[ req_ext ]
subjectAltName = @alt_names
extendedKeyUsage = serverAuth

[ alt_names ]
DNS.1 = broker
DNS.2 = localhost
IP.1 = 127.0.0.1
EOF

openssl req -new -nodes \
  -newkey rsa:4096 \
  -keyout "${CERT_DIR}/broker.key.pem" \
  -out "${CERT_DIR}/broker.csr" \
  -config "${CERT_DIR}/broker-openssl.cnf"

openssl x509 -req \
  -days 3650 \
  -in "${CERT_DIR}/broker.csr" \
  -CA "${CERT_DIR}/ca/ca.pem" \
  -CAkey "${CERT_DIR}/ca/ca-key.pem" \
  -CAcreateserial \
  -out "${CERT_DIR}/broker.pem" \
  -extensions req_ext \
  -extfile "${CERT_DIR}/broker-openssl.cnf"

openssl pkcs12 -export \
  -name broker \
  -in "${CERT_DIR}/broker.pem" \
  -inkey "${CERT_DIR}/broker.key.pem" \
  -out "${CERT_DIR}/broker.p12" \
  -password "pass:${PASSWORD}"

keytool -importkeystore \
  -deststorepass "${PASSWORD}" \
  -destkeypass "${PASSWORD}" \
  -destkeystore "${CERT_DIR}/broker.keystore.jks" \
  -srckeystore "${CERT_DIR}/broker.p12" \
  -srcstoretype PKCS12 \
  -srcstorepass "${PASSWORD}" \
  -alias broker \
  -noprompt

keytool -keystore "${CERT_DIR}/broker.truststore.jks" \
  -alias CARoot \
  -import \
  -file "${CERT_DIR}/ca/ca.pem" \
  -storepass "${PASSWORD}" \
  -noprompt

keytool -keystore "${CERT_DIR}/client.truststore.jks" \
  -alias CARoot \
  -import \
  -file "${CERT_DIR}/ca/ca.pem" \
  -storepass "${PASSWORD}" \
  -noprompt

cat > "${CERT_DIR}/bootstrap-openssl.cnf" <<'EOF'
[ req ]
prompt = no
distinguished_name = dn
req_extensions = req_ext

[ dn ]
CN = bootstrap

[ req_ext ]
subjectAltName = @alt_names
extendedKeyUsage = serverAuth

[ alt_names ]
DNS.1 = bootstrap
DNS.2 = localhost
IP.1 = 127.0.0.1
EOF

openssl req -new -nodes \
  -newkey rsa:4096 \
  -keyout "${CERT_DIR}/bootstrap/bootstrap-key.pem" \
  -out "${CERT_DIR}/bootstrap/bootstrap.csr" \
  -config "${CERT_DIR}/bootstrap-openssl.cnf"

openssl x509 -req \
  -days 3650 \
  -in "${CERT_DIR}/bootstrap/bootstrap.csr" \
  -CA "${CERT_DIR}/ca/ca.pem" \
  -CAkey "${CERT_DIR}/ca/ca-key.pem" \
  -CAcreateserial \
  -out "${CERT_DIR}/bootstrap/bootstrap.pem" \
  -extensions req_ext \
  -extfile "${CERT_DIR}/bootstrap-openssl.cnf"

printf '%s' "${PASSWORD}" > "${CERT_DIR}/keystore_creds"
printf '%s' "${PASSWORD}" > "${CERT_DIR}/key_creds"
printf '%s' "${PASSWORD}" > "${CERT_DIR}/truststore_creds"

echo "Generated certificates under ${CERT_DIR}"
