package server

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"

	"kafentry/config"
	"kafentry/kafka"
	"kafentry/metrics"
)

type proxyCollector interface {
	ProxyRequest(frame []byte) ([]byte, error)
}

type Server struct {
	cfg       config.Server
	collector proxyCollector
	logger    *slog.Logger
	listener  net.Listener
	wg        sync.WaitGroup
	metrics   *metrics.Reporter
}

func New(cfg config.Server, collector proxyCollector, logger *slog.Logger, reporter *metrics.Reporter) *Server {
	return &Server{
		cfg:       cfg,
		collector: collector,
		logger:    logger,
		metrics:   reporter,
	}
}

func (s *Server) Start() error {
	listener, err := tls.Listen("tcp", fmt.Sprintf("%s:%d", s.cfg.Host, s.cfg.Port), s.cfg.TLSConfig)
	if err != nil {
		return err
	}
	s.listener = listener

	s.logger.Info("bootstrap server listening", "host", s.cfg.Host, "port", s.cfg.Port)

	s.wg.Add(1)
	go s.acceptLoop()
	return nil
}

func (s *Server) Stop(context.Context) error {
	if s.listener != nil {
		_ = s.listener.Close()
	}
	s.wg.Wait()
	return nil
}

func (s *Server) acceptLoop() {
	defer s.wg.Done()
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			return
		}
		s.wg.Add(1)
		go s.handleConn(conn)
	}
}

func (s *Server) handleConn(conn net.Conn) {
	defer s.wg.Done()
	defer conn.Close()
	if s.metrics != nil {
		s.metrics.ClientConnectionOpened()
		defer s.metrics.ClientConnectionClosed()
	}

	if tlsConn, ok := conn.(*tls.Conn); ok {
		start := time.Now()
		if err := tlsConn.Handshake(); err != nil {
			s.logger.Warn("client handshake failed", "peer", conn.RemoteAddr().String(), "error", err)
			return
		}
		if s.metrics != nil {
			s.metrics.ObserveTLSHandshake(time.Since(start))
		}
	}

	peer := conn.RemoteAddr().String()
	for {
		start := time.Now()
		payload, err := kafka.ReadFrame(conn)
		if err != nil {
			if err != io.EOF {
				s.logger.Warn("client connection error", "peer", peer, "error", err)
			}
			return
		}
		if s.metrics != nil {
			s.metrics.ObserveClientBytesIn(len(payload) + 4)
		}

		header, err := kafka.DecodeRequestHeader(payload)
		if err != nil {
			s.logger.Warn("invalid client request frame", "peer", peer, "error", err)
			return
		}

		if header.APIKey != kafka.APIKeyMetadata && header.APIKey != 10 && header.APIKey != 18 {
			s.logger.Info("relaying non-bootstrap api request",
				"peer", peer,
				"apiKey", header.APIKey,
				"apiVersion", header.APIVersion,
			)
		}

		response, err := s.collector.ProxyRequest(kafka.EncodeFrame(payload))
		if err != nil {
			if s.metrics != nil {
				s.metrics.ObserveRequest(header.APIKey, header.APIVersion, "error", time.Since(start))
				s.metrics.ObserveResponse(header.APIKey, header.APIVersion, "error")
			}
			s.logger.Warn("bootstrap relay failed",
				"peer", peer,
				"apiKey", header.APIKey,
				"apiVersion", header.APIVersion,
				"error", err,
			)
			return
		}

		if _, err := conn.Write(response); err != nil {
			if s.metrics != nil {
				s.metrics.ObserveRequest(header.APIKey, header.APIVersion, "error", time.Since(start))
				s.metrics.ObserveResponse(header.APIKey, header.APIVersion, "error")
			}
			s.logger.Warn("client write failed", "peer", peer, "error", err)
			return
		}
		if s.metrics != nil {
			s.metrics.ObserveClientBytesOut(len(response))
			s.metrics.ObserveRequest(header.APIKey, header.APIVersion, "success", time.Since(start))
			s.metrics.ObserveResponse(header.APIKey, header.APIVersion, "success")
		}
	}
}
