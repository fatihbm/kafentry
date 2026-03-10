#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
TEST_DIR="${ROOT_DIR}/testing"
COMPOSE_FILE="compose.cp-7.8.yml"
TOPIC="${TOPIC:-demo.orders}"
MESSAGE="${MESSAGE:-hello-bootstrap}"
GROUP_ID="${GROUP_ID:-demo-cg}"
STAGE_ROOT="${STAGE_ROOT:-}"

log() {
  printf '[smoke-test] %s\n' "$*"
}

cleanup() {
  log "Tearing down test stack"
  podman compose -f "${COMPOSE_FILE}" down -v >/dev/null 2>&1 || true
}

wait_for_log() {
  local container_name="$1"
  local pattern="$2"
  local timeout_secs="$3"
  local elapsed=0

  while (( elapsed < timeout_secs )); do
    if podman logs "${container_name}" 2>/dev/null | grep -q "${pattern}"; then
      return 0
    fi
    sleep 2
    elapsed=$((elapsed + 2))
  done

  log "Timed out waiting for log pattern: ${pattern} in ${container_name}"
  podman ps --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}' || true
  podman logs "${container_name}" || true
  return 1
}

wait_for_topic_metadata() {
  local pattern="$1"
  local timeout_secs="$2"
  local elapsed=0

  while (( elapsed < timeout_secs )); do
    if podman logs bootstrap 2>/dev/null | grep -q "${pattern}"; then
      return 0
    fi
    sleep 2
    elapsed=$((elapsed + 2))
  done

  log "Timed out waiting for bootstrap log pattern: ${pattern}"
  podman ps --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}' || true
  podman logs bootstrap || true
  return 1
}

assert_contains() {
  local haystack="$1"
  local needle="$2"
  if [[ "${haystack}" != *"${needle}"* ]]; then
    printf 'Expected output to contain: %s\nActual output:\n%s\n' "${needle}" "${haystack}" >&2
    exit 1
  fi
}

trap cleanup EXIT

if [[ "${ROOT_DIR}" == /Volumes/* ]]; then
  if [[ -z "${STAGE_ROOT}" ]]; then
    STAGE_ROOT="$(mktemp -d /tmp/kafentry.XXXXXX)"
  fi
  log "Staging workspace under ${STAGE_ROOT} because Podman cannot mount /Volumes paths"
  rm -rf "${STAGE_ROOT}"
  mkdir -p "${STAGE_ROOT}"
  rsync -a --delete "${ROOT_DIR}/" "${STAGE_ROOT}/"
  exec "${STAGE_ROOT}/testing/smoke-test.sh"
fi

cd "${TEST_DIR}"

log "Generating certificates"
"${TEST_DIR}/generate-certs.sh" >/dev/null

log "Recreating Podman stack"
podman compose -f "${COMPOSE_FILE}" down -v >/dev/null 2>&1 || true
podman compose -f "${COMPOSE_FILE}" up --build -d >/dev/null

log "Waiting for broker and bootstrap readiness"
wait_for_log broker 'Kafka Server started' 120
wait_for_log bootstrap 'metadata refresh succeeded' 120

log "Preparing client truststore and SSL config"
podman cp "${TEST_DIR}/certs/client.truststore.jks" client:/tmp/client.truststore.jks >/dev/null
podman exec client sh -lc 'printf "%s\n" \
"security.protocol=SSL" \
"ssl.truststore.location=/tmp/client.truststore.jks" \
"ssl.truststore.password=changeit" \
"ssl.endpoint.identification.algorithm=" \
> /tmp/client.properties'

log "Creating topic through bootstrap"
podman exec client kafka-topics \
  --bootstrap-server bootstrap:9092 \
  --command-config /tmp/client.properties \
  --create \
  --if-not-exists \
  --topic "${TOPIC}" \
  --partitions 1 \
  --replication-factor 1 >/tmp/kafentry-smoke-topic.out 2>/tmp/kafentry-smoke-topic.err || {
    cat /tmp/kafentry-smoke-topic.err >&2
    exit 1
  }

  log "Waiting for topic metadata refresh"
  wait_for_topic_metadata "\"topics\":1" 30

log "Producing test message"
podman exec client sh -lc "printf '${MESSAGE}\n' | kafka-console-producer \
  --bootstrap-server bootstrap:9092 \
  --producer.config /tmp/client.properties \
  --topic '${TOPIC}'" >/tmp/kafentry-smoke-producer.out 2>/tmp/kafentry-smoke-producer.err || {
    cat /tmp/kafentry-smoke-producer.err >&2
    exit 1
  }

log "Consuming test message"
consumer_output="$(podman exec client kafka-console-consumer \
  --bootstrap-server bootstrap:9092 \
  --consumer.config /tmp/client.properties \
  --topic "${TOPIC}" \
  --group "${GROUP_ID}" \
  --from-beginning \
  --max-messages 1 \
  --timeout-ms 10000 2>&1)"

assert_contains "${consumer_output}" "${MESSAGE}"
assert_contains "${consumer_output}" "Processed a total of 1 messages"

log "Smoke test passed"
printf '%s\n' "${consumer_output}"
