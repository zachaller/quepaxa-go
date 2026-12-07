package kube

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// peerTLS returns a mutual TLS configuration from the files in dir
// (tls.crt, tls.key, ca.crt). The certificate and key are reloaded when
// the files change, as they do when cert-manager renews the mounted
// Secret, so long-lived pods keep handshaking with a valid certificate.
// The CA bundle is read once: to rotate the CA, first publish a bundle
// holding both CAs and roll the Deployment.
func peerTLS(dir, serverName string) (*tls.Config, error) {
	caPEM, err := os.ReadFile(filepath.Join(dir, "ca.crt"))
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("no CA certificates in ca.crt")
	}
	r := &certReloader{certFile: filepath.Join(dir, "tls.crt"), keyFile: filepath.Join(dir, "tls.key")}
	if _, err := r.get(); err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion: tls.VersionTLS13,
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			return r.get()
		},
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return r.get()
		},
		RootCAs:    pool,
		ClientCAs:  pool,
		ClientAuth: tls.RequireAndVerifyClientCert,
		ServerName: serverName,
	}, nil
}

// reloadCheck bounds how often the certificate files are checked.
var reloadCheck = 10 * time.Second

type certReloader struct {
	certFile, keyFile string

	mu      sync.Mutex
	cert    *tls.Certificate
	stamp   string
	checked time.Time
}

func (r *certReloader) get() (*tls.Certificate, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cert != nil && time.Since(r.checked) < reloadCheck {
		return r.cert, nil
	}
	r.checked = time.Now()
	stamp, err := fileStamp(r.certFile, r.keyFile)
	if err == nil && stamp == r.stamp && r.cert != nil {
		return r.cert, nil
	}
	cert, lerr := tls.LoadX509KeyPair(r.certFile, r.keyFile)
	if lerr != nil {
		if r.cert != nil {
			// A half-written update: keep the last good pair and retry.
			r.checked = time.Time{}
			return r.cert, nil
		}
		return nil, fmt.Errorf("loading the peer certificate: %w", lerr)
	}
	r.cert, r.stamp = &cert, stamp
	return r.cert, nil
}

// fileStamp identifies the files' current contents by size and
// modification time (a Secret volume update replaces them atomically).
func fileStamp(files ...string) (string, error) {
	s := ""
	for _, f := range files {
		fi, err := os.Stat(f)
		if err != nil {
			return "", err
		}
		s += fmt.Sprintf("%d:%d;", fi.Size(), fi.ModTime().UnixNano())
	}
	return s, nil
}
