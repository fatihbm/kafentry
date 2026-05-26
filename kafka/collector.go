package kafka

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"kafentry/config"
	"kafentry/metrics"
)

type Snapshot struct {
	ClusterName string
	Brokers     []config.Broker
	Topics      int
	RefreshedAt time.Time
	Source      string
}

type MetadataCollector struct {
	config      config.Cluster
	logger      *slog.Logger
	seedBrokers []config.Broker
	metrics     *metrics.Reporter

	mu                sync.RWMutex
	discoveredBrokers []config.Broker
	snapshot          Snapshot
	correlationID     atomic.Int32
}

func NewMetadataCollector(cfg config.Cluster, logger *slog.Logger, reporter *metrics.Reporter) *MetadataCollector {
	return &MetadataCollector{
		config:      cfg,
		logger:      logger,
		seedBrokers: append([]config.Broker(nil), cfg.SeedBrokers...),
		metrics:     reporter,
		snapshot: Snapshot{
			ClusterName: cfg.Name,
		},
	}
}

func (c *MetadataCollector) Start(ctx context.Context) {
	if err := c.refresh(); err != nil {
		c.logger.Warn("initial metadata refresh failed; continuing with retries", "error", err)
	}

	ticker := time.NewTicker(c.config.RefreshIntervalD)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := c.refresh(); err != nil {
				c.logger.Error("periodic metadata refresh failed", "error", err)
			}
		}
	}
}

func (c *MetadataCollector) ProxyRequest(frame []byte) ([]byte, error) {
	var lastErr error
	for _, broker := range c.candidates() {
		response, err := c.sendRawRequest(broker, frame, c.config.RequestTimeoutD)
		if err == nil {
			if c.metrics != nil {
				c.metrics.ObserveUpstreamRequest(brokerAddr(broker), "success")
			}
			return response, nil
		}
		lastErr = err
		if c.metrics != nil {
			c.metrics.ObserveUpstreamRequest(brokerAddr(broker), "error")
			c.metrics.ObserveUpstreamFailure(brokerAddr(broker), classifyError(err))
		}
		c.logger.Warn("bootstrap relay attempt failed", "broker", brokerAddr(broker), "error", err)
	}

	if lastErr == nil {
		lastErr = fmt.Errorf("no brokers available for request relay")
	}
	return nil, lastErr
}

func (c *MetadataCollector) refresh() error {
	start := time.Now()
	var lastErr error
	for _, broker := range c.candidates() {
		metadata, err := c.fetchMetadata(broker)
		if err == nil {
			c.applyMetadata(broker, metadata)
			if c.metrics != nil {
				c.metrics.ObserveMetadataRefresh("success", time.Since(start))
			}
			return nil
		}
		lastErr = err
		if c.metrics != nil {
			c.metrics.ObserveUpstreamRequest(brokerAddr(broker), "error")
			c.metrics.ObserveUpstreamFailure(brokerAddr(broker), classifyError(err))
		}
		c.logger.Warn("metadata refresh attempt failed", "broker", brokerAddr(broker), "error", err)
	}

	if lastErr == nil {
		lastErr = fmt.Errorf("no brokers available for metadata refresh")
	}
	if c.metrics != nil {
		c.metrics.ObserveMetadataRefresh("error", time.Since(start))
	}
	return lastErr
}

func (c *MetadataCollector) fetchMetadata(broker config.Broker) (MetadataResponse, error) {
	correlationID := c.correlationID.Add(1)
	return c.sendParsedRequest(
		broker,
		BuildMetadataRequest(correlationID),
		c.config.RequestTimeoutD,
		func(payload []byte) (MetadataResponse, error) {
			response, err := ParseMetadataResponseV0(payload)
			if err != nil {
				return MetadataResponse{}, err
			}
			if response.CorrelationID != correlationID {
				return MetadataResponse{}, CorrelationMismatch(correlationID, response.CorrelationID)
			}
			return response, nil
		},
	)
}

func (c *MetadataCollector) sendRawRequest(
	broker config.Broker,
	frame []byte,
	timeout time.Duration,
) ([]byte, error) {
	payload, err := c.readResponsePayload(broker, frame, timeout)
	if err != nil {
		return nil, err
	}
	return EncodeFrame(payload), nil
}

func (c *MetadataCollector) sendParsedRequest(
	broker config.Broker,
	frame []byte,
	timeout time.Duration,
	parse func([]byte) (MetadataResponse, error),
) (MetadataResponse, error) {
	payload, err := c.readResponsePayload(broker, frame, timeout)
	if err != nil {
		return MetadataResponse{}, err
	}
	return parse(payload)
}

func (c *MetadataCollector) readResponsePayload(
	broker config.Broker,
	frame []byte,
	timeout time.Duration,
) ([]byte, error) {
	start := time.Now()
	dialer := &net.Dialer{Timeout: c.config.ConnectTimeoutD}
	tlsCfg := c.config.TLSConfig.Clone()
	if tlsCfg.ServerName == "" {
		tlsCfg.ServerName = broker.Host
	}

	conn, err := tls.DialWithDialer(dialer, "tcp", brokerAddr(broker), tlsCfg)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	_ = conn.SetDeadline(time.Now().Add(timeout))
	if _, err := conn.Write(frame); err != nil {
		return nil, err
	}

	payload, err := ReadFrame(conn)
	if err != nil {
		if err == io.EOF {
			return nil, fmt.Errorf("broker closed connection")
		}
		return nil, err
	}
	if c.metrics != nil {
		if header, err := DecodeRequestHeader(frame[4:]); err == nil {
			c.metrics.ObserveUpstreamRoundtrip(brokerAddr(broker), header.APIKey, time.Since(start))
		}
	}
	return payload, nil
}

func (c *MetadataCollector) applyMetadata(source config.Broker, metadata MetadataResponse) {
	brokers := make([]config.Broker, 0, len(metadata.Brokers))
	for _, broker := range metadata.Brokers {
		brokers = append(brokers, config.Broker{
			Host: broker.Host,
			Port: int(broker.Port),
		})
	}

	c.mu.Lock()
	c.discoveredBrokers = brokers
	c.snapshot = Snapshot{
		ClusterName: c.config.Name,
		Brokers:     append([]config.Broker(nil), brokers...),
		Topics:      len(metadata.Topics),
		RefreshedAt: time.Now().UTC(),
		Source:      brokerAddr(source),
	}
	c.mu.Unlock()

	c.logger.Info("metadata refresh succeeded",
		"broker", brokerAddr(source),
		"brokers", len(brokers),
		"topics", len(metadata.Topics),
	)
	if c.metrics != nil {
		c.metrics.SetMetadataSnapshot(len(brokers), len(metadata.Topics), c.snapshot.RefreshedAt)
	}
}

func (c *MetadataCollector) SnapshotRefreshedAt() (time.Time, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.snapshot.RefreshedAt.IsZero() {
		return time.Time{}, false
	}
	return c.snapshot.RefreshedAt, true
}

func (c *MetadataCollector) candidates() []config.Broker {
	c.mu.RLock()
	discovered := append([]config.Broker(nil), c.discoveredBrokers...)
	c.mu.RUnlock()
	return dedupeBrokers(append(discovered, c.seedBrokers...))
}

func dedupeBrokers(brokers []config.Broker) []config.Broker {
	seen := make(map[string]struct{}, len(brokers))
	deduped := make([]config.Broker, 0, len(brokers))
	for _, broker := range brokers {
		key := brokerAddr(broker)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		deduped = append(deduped, broker)
	}
	return deduped
}

func brokerAddr(broker config.Broker) string {
	return fmt.Sprintf("%s:%d", broker.Host, broker.Port)
}

func classifyError(err error) string {
	switch {
	case err == nil:
		return "none"
	case errors.Is(err, io.EOF):
		return "eof"
	default:
		if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
			return "timeout"
		}
		return "other"
	}
}
