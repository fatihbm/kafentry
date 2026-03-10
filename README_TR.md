# Kafentry

Kafentry, sadece `bootstrap.servers` değiştirilebilen ortamlarda çalışan Kafka istemcileri için bir bootstrap ve metadata relay servisidir. Bu servis, istemcinin ilk Kafka bağlantısını karşılar, bootstrap aşamasındaki Kafka protocol isteklerini upstream cluster’a relay eder ve istemcinin daha sonra gerçek broker’larla doğrudan konuşmasına izin verir.

## Problem

Bu proje şu problemi çözmek için yazıldı:

- istemcilerde uygulama kodu değiştirilemiyor
- sadece bootstrap adresi değiştirilebiliyor
- istemcilerin ilk metadata ve coordinator keşfini merkezi bir servisten yapması isteniyor
- bootstrap sonrasında veri trafiğinin gerçek Kafka broker’larına gitmesi isteniyor

## Solution overview

Servis şunları yapar:

- Kafka client’tan gelen ilk TLS bağlantısını kabul eder
- upstream Kafka cluster’a tanımlı seed broker’lar üzerinden bağlanır
- cluster metadata’sını düzenli olarak yeniler
- bootstrap aşamasındaki Kafka request’lerini upstream cluster’a relay eder
- istemciye gerçek broker ve coordinator bilgisini döner

İstemci bootstrap sonrasında doğrudan Kafka broker’larına geçer.

## What this service is

- client bootstrap endpoint’i
- metadata ve coordinator discovery katmanı
- upstream cluster metadata cache’i tutan bir servis
- veri path’inin önünde durmayan, bootstrap odaklı bir katman

## What this service is not

- full Kafka proxy değil
- topic router değil
- produce/fetch veri trafiğini sürekli üstünden geçiren bir gateway değil
- çalışan client’ları anlık olarak başka cluster’a zorla taşıyan bir çözüm değil

Client bootstrap sonrası gerçek broker’larla konuşur. Ancak normal Kafka davranışı gereği metadata refresh veya reconnect anlarında tekrar bootstrap servisine dönebilir.

## Request flow

1. Client `bootstrap.servers=<bootstrap-host>:9092` ile başlar.
2. Bootstrap service ilk TLS bağlantısını kabul eder.
3. Servis bootstrap aşamasındaki Kafka request’lerini upstream cluster’a relay eder.
4. Client broker ve coordinator metadata’sını alır.
5. Client gerçek Kafka broker’larına geçer.

## Assumptions and requirements

Bu servisin doğru çalışması için şu varsayımlar sağlanmalıdır:

- upstream cluster `advertised.listeners` değerleri client’ın erişebildiği gerçek adresler olmalı
- upstream Kafka cluster TLS ayarları doğru olmalı
- bootstrap service’in sunduğu server certificate istemciler tarafından güvenilir olmalı
- upstream cluster’a erişmek için gereken CA, client cert ve key dosyaları hazır olmalı
- servis bootstrap/discovery katmanıdır; steady-state produce/consume trafiği broker’lara gider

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

Runtime config `CONFIG_PATH` üzerinden JSON olarak yüklenir.

Örnek:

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

Önemli alanlar:

- `cluster.seedBrokers`: ilk metadata keşfi için başlangıç broker listesi
- `cluster.refreshIntervalMs`: metadata yenileme sıklığı
- `cluster.connectTimeoutMs`: upstream bağlantı timeout’u
- `cluster.requestTimeoutMs`: upstream request timeout’u
- `cluster.tls`: upstream Kafka TLS ayarları
- `server.host` ve `server.port`: client-facing bootstrap endpoint
- `server.tls`: istemcilere sunulan TLS certificate ve key
- `metrics.host`, `metrics.port`, `metrics.path`: Prometheus endpoint ayarları

`seedBrokers` sadece başlangıç ve recovery için kullanılır. Servis başarılı metadata refresh sonrasında discovered broker listesini kullanır.

## Metrics

Servis Prometheus metriklerini HTTP üzerinden `promhttp` ile expose eder.

Varsayılan endpoint:

```text
http://127.0.0.1:8080/metrics
```

Önemli custom metrikler:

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

Standard Go ve process collector’ları da export edilir:

- `process_resident_memory_bytes`
- `process_cpu_seconds_total`
- `go_gc_duration_seconds`
- `go_memstats_*`

## Running without Docker

Go kuruluysa servis host üzerinde doğrudan çalıştırılabilir.

### 1. Config hazırla

```bash
cp examples/config.example.json ./config.json
```

Kendi ortamına göre güncelle:

- `cluster.seedBrokers`
- `cluster.tls`
- `server.tls`
- gerekirse `metrics`

### 2. TLS dosyalarını hazırla

Gerekenler:

- upstream Kafka cluster’a bağlanmak için CA ve gerekiyorsa client cert/key
- bootstrap listener için server cert/key

### 3. Servisi çalıştır

```bash
CONFIG_PATH=./config.json go run .
```

veya:

```bash
go build -o kafentry .
CONFIG_PATH=./config.json ./kafentry
```

### 4. Client ayarı

Kafka client:

```text
bootstrap.servers=<your-bootstrap-host>:9092
```

## Local test stack

Local Podman stack şunları içerir:

- Confluent Kafka `7.8.x` broker with `SSL`
- bootstrap service container
- Kafka CLI içeren sleeping client container

Bu local stack `SSL` test eder, `SASL_SSL` test etmez.

## Smoke test

Repo kökünden:

```bash
./testing/smoke-test.sh
```

Bu script:

- test sertifikalarını üretir
- Podman stack’i ayağa kaldırır
- broker ve bootstrap readiness bekler
- bootstrap üzerinden topic oluşturur
- bir mesaj produce eder
- aynı mesajı consume eder

Beklenen başarılı çıktı:

```text
[smoke-test] Smoke test passed
hello-bootstrap
Processed a total of 1 messages
```

## Manual test

### 1. Podman başlat

```bash
podman machine init
podman machine start
podman info
podman compose version
```

### 2. Sertifikaları üret

Repo kökünden:

```bash
./testing/generate-certs.sh
```

### 3. Stack’i başlat

```bash
cd testing
podman compose -f compose.cp-7.8.yml up --build -d
podman compose -f compose.cp-7.8.yml ps
```

### 4. Client SSL config hazırla

`testing/` içinde:

```bash
podman cp certs/client.truststore.jks client:/tmp/client.truststore.jks

podman exec client sh -lc 'printf "%s\n" \
"security.protocol=SSL" \
"ssl.truststore.location=/tmp/client.truststore.jks" \
"ssl.truststore.password=changeit" \
"ssl.endpoint.identification.algorithm=" \
> /tmp/client.properties'
```

Opsiyonel kontrol:

```bash
podman exec client ls -l /tmp/client.properties /tmp/client.truststore.jks
```

### 5. Topic oluştur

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

### 6. Mesaj üret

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

### 7. Mesaj tüket

```bash
podman exec -it client kafka-console-consumer \
  --bootstrap-server bootstrap:9092 \
  --consumer.config /tmp/client.properties \
  --topic demo.orders \
  --group demo-cg \
  --from-beginning
```

### 8. Logları izle

```bash
podman compose -f compose.cp-7.8.yml logs -f bootstrap broker
```

### 9. Metrikleri kontrol et

```bash
podman exec bootstrap wget -qO- http://127.0.0.1:8080/metrics | head
```

### 10. Stack’i kapat

```bash
podman compose -f compose.cp-7.8.yml down -v
```

## Production notes

- Bu servis bootstrap/discovery katmanıdır, data plane proxy değildir.
- `advertised.listeners` client erişimine uygun değilse istemci bootstrap sonrası ilerleyemez.
- Tek instance ile başlanabilir ama production’da birden fazla replica ve L4/LB düşünülmelidir.
- Reconnect storm ve metadata refresh patlamaları için kapasite testi yapılmalıdır.
- Local test stack Confluent Kafka `7.8.x` üstünde doğrulanmıştır.
