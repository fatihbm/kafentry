package metrics

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"time"

	"kafentry/config"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Reporter struct {
	logger   *slog.Logger
	registry *prometheus.Registry
	server   *http.Server

	clientConnectionsTotal    prometheus.Counter
	clientConnectionsActive   prometheus.Gauge
	requestsTotal             *prometheus.CounterVec
	responsesTotal            *prometheus.CounterVec
	bytesInTotal              prometheus.Counter
	bytesOutTotal             prometheus.Counter
	requestDuration           *prometheus.HistogramVec
	upstreamRoundtrip         *prometheus.HistogramVec
	tlsHandshakeDuration      prometheus.Histogram
	metadataRefreshTotal      *prometheus.CounterVec
	metadataRefreshDuration   prometheus.Histogram
	metadataAgeSeconds        prometheus.Gauge
	upstreamBrokersDiscovered prometheus.Gauge
	upstreamTopicsDiscovered  prometheus.Gauge
	upstreamRequestsTotal     *prometheus.CounterVec
	upstreamFailuresTotal     *prometheus.CounterVec
	configSeedBrokers         prometheus.Gauge
}

func NewReporter(cfg config.Metrics, cluster config.Cluster, logger *slog.Logger) *Reporter {
	registry := prometheus.NewRegistry()

	r := &Reporter{
		logger:   logger,
		registry: registry,
		clientConnectionsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "bootstrap_client_connections_total",
			Help: "Total accepted client connections.",
		}),
		clientConnectionsActive: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "bootstrap_client_connections_active",
			Help: "Current active client connections.",
		}),
		requestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "bootstrap_requests_total",
			Help: "Total bootstrap requests by api key, version, and result.",
		}, []string{"api_key", "api_version", "result"}),
		responsesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "bootstrap_responses_total",
			Help: "Total bootstrap responses by api key, version, and result.",
		}, []string{"api_key", "api_version", "result"}),
		bytesInTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "bootstrap_bytes_in_total",
			Help: "Total bytes received from clients.",
		}),
		bytesOutTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "bootstrap_bytes_out_total",
			Help: "Total bytes sent to clients.",
		}),
		requestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "bootstrap_request_duration_seconds",
			Help:    "End-to-end bootstrap request duration.",
			Buckets: prometheus.DefBuckets,
		}, []string{"api_key", "api_version"}),
		upstreamRoundtrip: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "bootstrap_upstream_roundtrip_seconds",
			Help:    "Upstream roundtrip duration by broker and api key.",
			Buckets: prometheus.DefBuckets,
		}, []string{"broker", "api_key"}),
		tlsHandshakeDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "bootstrap_tls_handshake_duration_seconds",
			Help:    "TLS handshake duration for client connections.",
			Buckets: prometheus.DefBuckets,
		}),
		metadataRefreshTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "bootstrap_metadata_refresh_total",
			Help: "Metadata refresh attempts by result.",
		}, []string{"result"}),
		metadataRefreshDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "bootstrap_metadata_refresh_duration_seconds",
			Help:    "Metadata refresh duration.",
			Buckets: prometheus.DefBuckets,
		}),
		metadataAgeSeconds: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "bootstrap_metadata_age_seconds",
			Help: "Age in seconds of the latest successful metadata snapshot.",
		}),
		upstreamBrokersDiscovered: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "bootstrap_upstream_brokers_discovered",
			Help: "Number of upstream brokers in the latest metadata snapshot.",
		}),
		upstreamTopicsDiscovered: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "bootstrap_upstream_topics_discovered",
			Help: "Number of upstream topics in the latest metadata snapshot.",
		}),
		upstreamRequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "bootstrap_upstream_requests_total",
			Help: "Total upstream requests by broker and result.",
		}, []string{"broker", "result"}),
		upstreamFailuresTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "bootstrap_upstream_failures_total",
			Help: "Total upstream failures by broker and error type.",
		}, []string{"broker", "error_type"}),
		configSeedBrokers: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "bootstrap_config_seed_brokers",
			Help: "Configured number of seed brokers.",
		}),
	}

	registry.MustRegister(
		r.clientConnectionsTotal,
		r.clientConnectionsActive,
		r.requestsTotal,
		r.responsesTotal,
		r.bytesInTotal,
		r.bytesOutTotal,
		r.requestDuration,
		r.upstreamRoundtrip,
		r.tlsHandshakeDuration,
		r.metadataRefreshTotal,
		r.metadataRefreshDuration,
		r.metadataAgeSeconds,
		r.upstreamBrokersDiscovered,
		r.upstreamTopicsDiscovered,
		r.upstreamRequestsTotal,
		r.upstreamFailuresTotal,
		r.configSeedBrokers,
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "bootstrap_goroutines",
			Help: "Number of goroutines.",
		}, func() float64 {
			return float64(runtime.NumGoroutine())
		}),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "bootstrap_open_fds",
			Help: "Number of open file descriptors.",
		}, func() float64 {
			entries, err := os.ReadDir("/proc/self/fd")
			if err != nil {
				return 0
			}
			return float64(len(entries))
		}),
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	r.configSeedBrokers.Set(float64(len(cluster.SeedBrokers)))

	mux := http.NewServeMux()
	mux.Handle(cfg.Path, promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	r.server = &http.Server{
		Addr:              fmt.Sprintf("%s:%d", cfg.Host, cfg.Port),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	return r
}

func (r *Reporter) Start() {
	go func() {
		r.logger.Info("metrics server listening", "addr", r.server.Addr)
		if err := r.server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			r.logger.Error("metrics server failed", "error", err)
		}
	}()
}

func (r *Reporter) Stop(ctx context.Context) error {
	return r.server.Shutdown(ctx)
}

func (r *Reporter) ClientConnectionOpened() {
	r.clientConnectionsTotal.Inc()
	r.clientConnectionsActive.Inc()
}

func (r *Reporter) ClientConnectionClosed() {
	r.clientConnectionsActive.Dec()
}

func (r *Reporter) ObserveTLSHandshake(duration time.Duration) {
	r.tlsHandshakeDuration.Observe(duration.Seconds())
}

func (r *Reporter) ObserveClientBytesIn(size int) {
	r.bytesInTotal.Add(float64(size))
}

func (r *Reporter) ObserveClientBytesOut(size int) {
	r.bytesOutTotal.Add(float64(size))
}

func (r *Reporter) ObserveRequest(apiKey, apiVersion int16, result string, duration time.Duration) {
	r.requestsTotal.WithLabelValues(strconv.Itoa(int(apiKey)), strconv.Itoa(int(apiVersion)), result).Inc()
	r.requestDuration.WithLabelValues(strconv.Itoa(int(apiKey)), strconv.Itoa(int(apiVersion))).Observe(duration.Seconds())
}

func (r *Reporter) ObserveResponse(apiKey, apiVersion int16, result string) {
	r.responsesTotal.WithLabelValues(strconv.Itoa(int(apiKey)), strconv.Itoa(int(apiVersion)), result).Inc()
}

func (r *Reporter) ObserveMetadataRefresh(result string, duration time.Duration) {
	r.metadataRefreshTotal.WithLabelValues(result).Inc()
	r.metadataRefreshDuration.Observe(duration.Seconds())
}

func (r *Reporter) ObserveUpstreamRoundtrip(broker string, apiKey int16, duration time.Duration) {
	r.upstreamRoundtrip.WithLabelValues(broker, strconv.Itoa(int(apiKey))).Observe(duration.Seconds())
}

func (r *Reporter) ObserveUpstreamRequest(broker, result string) {
	r.upstreamRequestsTotal.WithLabelValues(broker, result).Inc()
}

func (r *Reporter) ObserveUpstreamFailure(broker, errorType string) {
	r.upstreamFailuresTotal.WithLabelValues(broker, errorType).Inc()
}

func (r *Reporter) SetMetadataSnapshot(brokers, topics int, refreshedAt time.Time) {
	r.upstreamBrokersDiscovered.Set(float64(brokers))
	r.upstreamTopicsDiscovered.Set(float64(topics))
	r.metadataAgeSeconds.Set(time.Since(refreshedAt).Seconds())
}
