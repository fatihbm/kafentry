# Kafentry

Kafentry is a Kafka bootstrap and metadata relay service for environments where only `bootstrap.servers` can be changed. It accepts the client's initial Kafka connection, relays bootstrap-stage Kafka protocol requests to an upstream cluster, and then allows the client to continue talking directly to the real brokers.

## Problem

This project was built to solve the following problem:

- application code in clients cannot be changed
- only the bootstrap address can be changed
- clients must perform their initial metadata and coordinator discovery through a central service
- after bootstrap, data traffic should go directly to the real Kafka brokers

## Solution overview

The service does the following:

- accepts the first TLS connection from the Kafka client
- connects to the upstream Kafka cluster through configured seed brokers
- refreshes cluster metadata continuously
- relays bootstrap-stage Kafka requests to the upstream cluster
- returns real broker and coordinator information to the client

After bootstrap, the client continues directly to Kafka brokers.

## What this service is

- a client bootstrap endpoint
- a metadata and coordinator discovery layer
- a service that keeps an upstream cluster metadata cache
- a bootstrap-focused layer that does not sit in the steady-state data path

## What this service is not

- not a full Kafka proxy
- not a topic router
- not a gateway that permanently carries produce or fetch traffic
- not a solution that force-migrates already running clients to another cluster instantly

After bootstrap, the client talks to real brokers. However, due to normal Kafka behavior, the client may come back to the bootstrap service during metadata refresh or reconnect events.

## Request flow

1. The client starts with `bootstrap.servers=<bootstrap-host>:9092`.
2. The bootstrap service accepts the initial TLS connection.
3. The service relays bootstrap-stage Kafka requests to the upstream cluster.
4. The client receives broker and coordinator metadata.
5. The client continues directly to Kafka brokers.

## Assumptions and requirements

For this service to work correctly, the following assumptions must hold:

- upstream cluster `advertised.listeners` must contain addresses reachable by the client
- upstream Kafka TLS settings must be correct
- the certificate served by the bootstrap service must be trusted by clients
- the CA, client cert, and key required to access the upstream cluster must be available
- this service is a bootstrap/discovery layer; steady-state produce and consume traffic goes to brokers

## Repository layout

- `main.go`: application entrypoint
- `config/config.go`: config loading and TLS setup
- `kafka/collector.go`: upstream metadata refresh and relay logic
- `kafka/protocol.go`: Kafka frame parsing helpers
- `server/server.go`: TLS listener and client connection loop
- `metrics/`: Prometheus metrics registry and HTTP exporter
- `examples/config.example.json`: example runtime config
- `testing/compose.cp-7.8.yml`: local Podman stack
- `testing/Dockerfile.bootstrap`: bootstrap service image
- `testing/Dockerfile.broker`: local Kafka broker image
- `testing/generate-certs.sh`: local test certificate generator
- `testing/smoke-test.sh`: end-to-end smoke test

## Configuration

Runtime config is loaded from `CONFIG_PATH` as JSON.

Example:

```json
{
  "cluster": {
    "name": "eu-prod-1",
    "seedBrokers": [
      { "host": "b1.eu-prod-1.example.com", "port": 9093 },
      { "host": "b2.eu-prod-1.example.com", "port": 9093 },
      { "host": "b3.eu-prod-1.example.com", "port": 9093 }
    ],
    "refreshIntervalMs": 30000,
    "connectTimeoutMs": 5000,
    "requestTimeoutMs": 5000,
    "tls": {
      "caFile": "./certs/upstream-ca.pem",
      "certFile": "./certs/upstream-client.pem",
      "keyFile": "./certs/upstream-client.key",
      "rejectUnauthorized": true,
      "servername": "b1.eu-prod-1.example.com"
    }
  },
  "server": {
    "host": "0.0.0.0",
    "port": 9092,
    "tls": {
      "certFile": "./certs/bootstrap-server.pem",
      "keyFile": "./certs/bootstrap-server.key"
    }
  },
  "metrics": {
    "host": "0.0.0.0",
    "port": 8080,
    "path": "/metrics"
  }
}
```

Important fields:

- `cluster.seedBrokers`: initial broker list used for metadata discovery
- `cluster.refreshIntervalMs`: metadata refresh interval
- `cluster.connectTimeoutMs`: upstream connection timeout
- `cluster.requestTimeoutMs`: upstream request timeout
- `cluster.tls`: upstream Kafka TLS settings
- `server.host` and `server.port`: client-facing bootstrap endpoint
- `server.tls`: TLS certificate and key presented to clients
- `metrics.host`, `metrics.port`, `metrics.path`: Prometheus endpoint settings

`seedBrokers` are used only for initial discovery and recovery. After a successful metadata refresh, the service uses the discovered broker list.

## Metrics

The service exposes Prometheus metrics over HTTP through `promhttp`.

Default endpoint:

```text
http://127.0.0.1:8080/metrics
```

Important custom metrics:

- `bootstrap_client_connections_total`
- `bootstrap_client_connections_active`
- `bootstrap_requests_total{api_key,api_version,result}`
- `bootstrap_responses_total{api_key,api_version,result}`
- `bootstrap_bytes_in_total`
- `bootstrap_bytes_out_total`
- `bootstrap_request_duration_seconds{api_key,api_version}`
- `bootstrap_upstream_roundtrip_seconds{broker,api_key}`
- `bootstrap_tls_handshake_duration_seconds`
- `bootstrap_metadata_refresh_total{result}`
- `bootstrap_metadata_refresh_duration_seconds`
- `bootstrap_metadata_age_seconds`
- `bootstrap_upstream_brokers_discovered`
- `bootstrap_upstream_topics_discovered`
- `bootstrap_upstream_requests_total{broker,result}`
- `bootstrap_upstream_failures_total{broker,error_type}`
- `bootstrap_config_seed_brokers`
- `bootstrap_goroutines`
- `bootstrap_open_fds`

Standard Go and process collectors are also exported:

- `process_resident_memory_bytes`
- `process_cpu_seconds_total`
- `go_gc_duration_seconds`
- `go_memstats_*`

## Running without Docker

If Go is installed, the service can be run directly on the host.

### 1. Prepare a config file

```bash
cp examples/config.example.json ./config.json
```

Update it for your environment:

- `cluster.seedBrokers`
- `cluster.tls`
- `server.tls`
- `metrics` if needed

### 2. Prepare TLS files

Required files:

- CA and, if needed, client cert/key for the upstream Kafka cluster
- server cert/key for the bootstrap listener

### 3. Run the service

```bash
CONFIG_PATH=./config.json go run .
```

or:

```bash
go build -o kafentry .
CONFIG_PATH=./config.json ./kafentry
```

### 4. Client setting

Kafka client:

```text
bootstrap.servers=<your-bootstrap-host>:9092
```

## Local test stack

The local Podman stack includes:

- Confluent Kafka `7.8.x` broker with `SSL`
- bootstrap service container
- sleeping client container with Kafka CLI tools

This local stack tests `SSL`, not `SASL_SSL`.

## Smoke test

From the repository root:

```bash
./testing/smoke-test.sh
```

This script:

- generates test certificates
- brings up the Podman stack
- waits for broker and bootstrap readiness
- creates a topic through bootstrap
- produces one message
- consumes the same message

Expected success output:

```text
[smoke-test] Smoke test passed
hello-bootstrap
Processed a total of 1 messages
```

## Manual test

### 1. Start Podman

```bash
podman machine init
podman machine start
podman info
podman compose version
```

### 2. Generate certificates

From the repository root:

```bash
./testing/generate-certs.sh
```

### 3. Start the stack

```bash
cd testing
podman compose -f compose.cp-7.8.yml up --build -d
podman compose -f compose.cp-7.8.yml ps
```

### 4. Prepare client SSL config

Inside `testing/`:

```bash
podman cp certs/client.truststore.jks client:/tmp/client.truststore.jks

podman exec client sh -lc 'printf "%s\n" \
"security.protocol=SSL" \
"ssl.truststore.location=/tmp/client.truststore.jks" \
"ssl.truststore.password=changeit" \
"ssl.endpoint.identification.algorithm=" \
> /tmp/client.properties'
```

Optional check:

```bash
podman exec client ls -l /tmp/client.properties /tmp/client.truststore.jks
```

### 5. Create a topic

```bash
podman exec client kafka-topics \
  --bootstrap-server bootstrap:9092 \
  --command-config /tmp/client.properties \
  --create \
  --if-not-exists \
  --topic demo.orders \
  --partitions 1 \
  --replication-factor 1
```

### 6. Produce messages

Interactive producer:

```bash
podman exec -it client kafka-console-producer \
  --bootstrap-server bootstrap:9092 \
  --producer.config /tmp/client.properties \
  --topic demo.orders
```

One-shot producer:

```bash
podman exec client sh -lc "printf 'hello-bootstrap\n' | kafka-console-producer \
  --bootstrap-server bootstrap:9092 \
  --producer.config /tmp/client.properties \
  --topic demo.orders"
```

### 7. Consume messages

```bash
podman exec -it client kafka-console-consumer \
  --bootstrap-server bootstrap:9092 \
  --consumer.config /tmp/client.properties \
  --topic demo.orders \
  --group demo-cg \
  --from-beginning
```

### 8. Inspect logs

```bash
podman compose -f compose.cp-7.8.yml logs -f bootstrap broker
```

### 9. Inspect metrics

```bash
podman exec bootstrap wget -qO- http://127.0.0.1:8080/metrics | head
```

### 10. Tear down

```bash
podman compose -f compose.cp-7.8.yml down -v
```

## Production notes

- This service is a bootstrap/discovery layer, not a data-plane proxy.
- If `advertised.listeners` are not reachable by the client, the client cannot proceed after bootstrap.
- A single instance is enough to start with, but production should consider multiple replicas and an L4/load balancer.
- Capacity testing is required for reconnect storms and metadata refresh bursts.
- The local stack has been validated against Confluent Kafka `7.8.x`.
