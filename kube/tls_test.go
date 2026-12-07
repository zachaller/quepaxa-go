package kube

import (
	"crypto/tls"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/zachaller/quepaxa-go/kube/internal/testcert"
)

func writeTLS(t *testing.T, dir string, ca *testcert.CA, issuer *testcert.CA, name string) {
	t.Helper()
	cert, key, err := issuer.Issue(name)
	if err != nil {
		t.Fatal(err)
	}
	for f, b := range map[string][]byte{"tls.crt": cert, "tls.key": key, "ca.crt": ca.PEM} {
		if err := os.WriteFile(filepath.Join(dir, f), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// handshake connects a client using cc to a server using sc and returns
// the serial number of the server's certificate, or the error.
func handshake(cc, sc *tls.Config) (string, error) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	srv := tls.Server(b, sc)
	errc := make(chan error, 1)
	go func() { errc <- srv.Handshake() }()
	cl := tls.Client(a, cc)
	_ = cl.SetDeadline(time.Now().Add(5 * time.Second))
	_ = srv.SetDeadline(time.Now().Add(5 * time.Second))
	if err := cl.Handshake(); err != nil {
		return "", err
	}
	if err := <-errc; err != nil {
		return "", err
	}
	return cl.ConnectionState().PeerCertificates[0].SerialNumber.String(), nil
}

func TestPeerTLSReload(t *testing.T) {
	old := reloadCheck
	reloadCheck = 0
	t.Cleanup(func() { reloadCheck = old })
	ca, err := testcert.NewCA()
	if err != nil {
		t.Fatal(err)
	}
	dirA, dirB := t.TempDir(), t.TempDir()
	writeTLS(t, dirA, ca, ca, DefaultServerName)
	writeTLS(t, dirB, ca, ca, DefaultServerName)
	a, err := peerTLS(dirA, DefaultServerName)
	if err != nil {
		t.Fatal(err)
	}
	b, err := peerTLS(dirB, DefaultServerName)
	if err != nil {
		t.Fatal(err)
	}
	s1, err := handshake(a, b)
	if err != nil {
		t.Fatal(err)
	}
	// Renewal: b's files change; the next handshake serves the new one.
	time.Sleep(10 * time.Millisecond) // a distinct modification time
	writeTLS(t, dirB, ca, ca, DefaultServerName)
	s2, err := handshake(a, b)
	if err != nil {
		t.Fatal(err)
	}
	if s1 == s2 {
		t.Fatal("renewed certificate not picked up")
	}
	// A half-written update keeps the last good pair.
	if err := os.WriteFile(filepath.Join(dirB, "tls.key"), []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}
	if s3, err := handshake(a, b); err != nil || s3 != s2 {
		t.Fatalf("during a partial update: %s %v (want %s)", s3, err, s2)
	}
	// A certificate from another CA is refused, either way round.
	other, err := testcert.NewCA()
	if err != nil {
		t.Fatal(err)
	}
	dirC := t.TempDir()
	writeTLS(t, dirC, ca, other, DefaultServerName)
	c, err := peerTLS(dirC, DefaultServerName)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handshake(c, a); err == nil {
		t.Fatal("client with a foreign certificate accepted")
	}
	if _, err := handshake(a, c); err == nil {
		t.Fatal("server with a foreign certificate accepted")
	}
	// A certificate for another name is refused.
	dirD := t.TempDir()
	writeTLS(t, dirD, ca, ca, "someone-else")
	d, err := peerTLS(dirD, DefaultServerName)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handshake(a, d); err == nil {
		t.Fatal("server certificate for another name accepted")
	}
}
