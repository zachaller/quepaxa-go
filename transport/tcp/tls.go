package tcp

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"os"
)

// MutualTLS returns a TLS configuration for the peer transport in which
// every connection is mutually authenticated: each side presents the
// certificate (certPEM, keyPEM) and verifies the other's against the CA
// bundle caPEM. Peers verify the name serverName rather than an address, so
// the members of a cluster can share one certificate issued for that name
// (for example one Kubernetes Secret mounted in every pod).
//
// A peer without a certificate signed by the CA cannot connect, and so cannot
// send proposals or membership changes.
func MutualTLS(certPEM, keyPEM, caPEM []byte, serverName string) (*tls.Config, error) {
	if serverName == "" {
		return nil, errors.New("tcp: MutualTLS needs a server name")
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("tcp: no CA certificates in caPEM")
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
		RootCAs:      pool,
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ServerName:   serverName,
	}, nil
}

// MutualTLSFiles is MutualTLS with the PEM blocks read from files.
func MutualTLSFiles(certFile, keyFile, caFile, serverName string) (*tls.Config, error) {
	var pems [3][]byte
	for i, f := range []string{certFile, keyFile, caFile} {
		b, err := os.ReadFile(f)
		if err != nil {
			return nil, err
		}
		pems[i] = b
	}
	return MutualTLS(pems[0], pems[1], pems[2], serverName)
}
