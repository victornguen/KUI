// Package tlsconfig loads TLS settings shared by the Kafka, Schema Registry
// and Kafka Connect clients.
package tlsconfig

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"os"
	"time"
)

// Config enables TLS. All files are optional: without CAFile the system roots
// are used, CertFile+KeyFile enable mTLS. HTTP clients use TLS for https://
// URLs and apply these settings when present.
type Config struct {
	Enabled            bool   `yaml:"enabled"`
	CAFile             string `yaml:"caFile"`
	CertFile           string `yaml:"certFile"`
	KeyFile            string `yaml:"keyFile"`
	InsecureSkipVerify bool   `yaml:"insecureSkipVerify"`
}

// Load builds a tls.Config.
func Load(config Config) (*tls.Config, error) {
	//nolint:gosec // G402: opt-in via insecureSkipVerify for self-signed servers.
	result := &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: config.InsecureSkipVerify}
	if config.CAFile != "" {
		ca, err := os.ReadFile(config.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read CA: %w", err)
		}
		result.RootCAs = x509.NewCertPool()
		if !result.RootCAs.AppendCertsFromPEM(ca) {
			return nil, errors.New("parse CA: no PEM certificates")
		}
	}
	if config.CertFile != "" || config.KeyFile != "" {
		pair, err := tls.LoadX509KeyPair(config.CertFile, config.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("load client certificate: %w", err)
		}
		result.Certificates = []tls.Certificate{pair}
	}
	return result, nil
}

// HTTPClient is a client with a timeout and, when config is set, its TLS settings.
func HTTPClient(config *Config) (*http.Client, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if config != nil {
		loaded, err := Load(*config)
		if err != nil {
			return nil, err
		}
		transport.TLSClientConfig = loaded
	}
	return &http.Client{Transport: transport, Timeout: 15 * time.Second}, nil
}
