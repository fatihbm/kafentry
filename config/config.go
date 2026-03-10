package config

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

type Broker struct {
	Host string `json:"host"`
	Port int    `json:"port"`
}

type TLSMaterial struct {
	CAFile             string `json:"caFile"`
	CertFile           string `json:"certFile"`
	KeyFile            string `json:"keyFile"`
	RejectUnauthorized *bool  `json:"rejectUnauthorized"`
	ServerName         string `json:"servername"`
}

type Cluster struct {
	Name             string      `json:"name"`
	SeedBrokers      []Broker    `json:"seedBrokers"`
	RefreshInterval  int         `json:"refreshIntervalMs"`
	ConnectTimeout   int         `json:"connectTimeoutMs"`
	RequestTimeout   int         `json:"requestTimeoutMs"`
	TLS              TLSMaterial `json:"tls"`
	RefreshIntervalD time.Duration
	ConnectTimeoutD  time.Duration
	RequestTimeoutD  time.Duration
	TLSConfig        *tls.Config
}

type Server struct {
	Host      string      `json:"host"`
	Port      int         `json:"port"`
	TLS       TLSMaterial `json:"tls"`
	TLSConfig *tls.Config
}

type Metrics struct {
	Host string `json:"host"`
	Port int    `json:"port"`
	Path string `json:"path"`
}

type fileConfig struct {
	Cluster Cluster `json:"cluster"`
	Server  Server  `json:"server"`
	Metrics Metrics `json:"metrics"`
}

type Config struct {
	Cluster Cluster
	Server  Server
	Metrics Metrics
}

func Load(configPath string) (*Config, error) {
	if configPath == "" {
		configPath = "./config.json"
	}

	resolved := filepath.Clean(configPath)
	raw, err := os.ReadFile(resolved)
	if err != nil {
		return nil, err
	}

	var fc fileConfig
	if err := json.Unmarshal(raw, &fc); err != nil {
		return nil, err
	}

	if len(fc.Cluster.SeedBrokers) == 0 {
		return nil, fmt.Errorf("cluster.seedBrokers must contain at least one broker")
	}

	fc.Cluster.RefreshIntervalD = durationOrDefault(fc.Cluster.RefreshInterval, 30*time.Second)
	fc.Cluster.ConnectTimeoutD = durationOrDefault(fc.Cluster.ConnectTimeout, 5*time.Second)
	fc.Cluster.RequestTimeoutD = durationOrDefault(fc.Cluster.RequestTimeout, 5*time.Second)

	clusterTLS, err := buildClientTLS(fc.Cluster.TLS)
	if err != nil {
		return nil, fmt.Errorf("cluster tls: %w", err)
	}
	serverTLS, err := buildServerTLS(fc.Server.TLS)
	if err != nil {
		return nil, fmt.Errorf("server tls: %w", err)
	}

	fc.Cluster.TLSConfig = clusterTLS
	fc.Server.TLSConfig = serverTLS
	if fc.Metrics.Host == "" {
		fc.Metrics.Host = "0.0.0.0"
	}
	if fc.Metrics.Port == 0 {
		fc.Metrics.Port = 8080
	}
	if fc.Metrics.Path == "" {
		fc.Metrics.Path = "/metrics"
	}

	return &Config{
		Cluster: fc.Cluster,
		Server:  fc.Server,
		Metrics: fc.Metrics,
	}, nil
}

func durationOrDefault(raw int, fallback time.Duration) time.Duration {
	if raw <= 0 {
		return fallback
	}
	return time.Duration(raw) * time.Millisecond
}

func buildClientTLS(material TLSMaterial) (*tls.Config, error) {
	rootCAs, err := readCA(material.CAFile)
	if err != nil {
		return nil, err
	}

	cfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		RootCAs:            rootCAs,
		ServerName:         material.ServerName,
		InsecureSkipVerify: !boolOrDefault(material.RejectUnauthorized, true),
	}

	if material.CertFile != "" || material.KeyFile != "" {
		cert, err := tls.LoadX509KeyPair(material.CertFile, material.KeyFile)
		if err != nil {
			return nil, err
		}
		cfg.Certificates = []tls.Certificate{cert}
	}

	return cfg, nil
}

func buildServerTLS(material TLSMaterial) (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(material.CertFile, material.KeyFile)
	if err != nil {
		return nil, err
	}

	cfg := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
	}

	if material.CAFile != "" {
		clientCAs, err := readCA(material.CAFile)
		if err != nil {
			return nil, err
		}
		cfg.ClientCAs = clientCAs
	}

	return cfg, nil
}

func readCA(path string) (*x509.CertPool, error) {
	if path == "" {
		return nil, nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(raw) {
		return nil, fmt.Errorf("failed to parse ca file %s", path)
	}
	return pool, nil
}

func boolOrDefault(value *bool, fallback bool) bool {
	if value == nil {
		return fallback
	}
	return *value
}
