package tcp

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"testing"
	"time"

	"github.com/zachaller/quepaxa-go/qpb"
)

// testCA issues certificates for tests.
type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func newTestCA(t *testing.T) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, _ := x509.ParseCertificate(der)
	return &testCA{cert: cert, key: key, pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

// issue returns a certificate and key, in PEM, for name.
func (ca *testCA) issue(t *testing.T, name string) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: name},
		DNSNames: []string{name}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	kb, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kb})
}

func (ca *testCA) mutual(t *testing.T, name string) *tls.Config {
	t.Helper()
	c, k := ca.issue(t, name)
	cfg, err := MutualTLS(c, k, ca.pem, "quepaxa-peer")
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func newTLS(t *testing.T, id qpb.ReplicaID, cfg *tls.Config, s *sink) *Transport {
	t.Helper()
	tr, err := New(Config{ID: id, ClusterID: 9, Listen: "127.0.0.1:0", TLS: cfg, Handler: s.handle})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

// TestMutualTLS: peers with certificates from the cluster CA talk; a peer
// with a certificate from another CA, or with no TLS at all, is refused.
func TestMutualTLS(t *testing.T) {
	ca, rogue := newTestCA(t), newTestCA(t)
	var s1, s2, s3, s4 sink
	a := newTLS(t, 1, ca.mutual(t, "quepaxa-peer"), &s1)
	b := newTLS(t, 2, ca.mutual(t, "quepaxa-peer"), &s2)
	c := newTLS(t, 3, rogue.mutual(t, "quepaxa-peer"), &s3)
	d := newT(t, 4, 9, &s4)
	for _, tr := range []*Transport{a, c, d} {
		tr.SetPeers(map[qpb.ReplicaID]string{2: b.Addr().String()})
	}
	hb := func(from qpb.ReplicaID) []qpb.Message {
		return []qpb.Message{{Type: qpb.MsgHeartbeat, From: from, To: 2, Commit: uint64(from)}}
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		a.Send(hb(1))
		c.Send(hb(3))
		d.Send(hb(4))
		time.Sleep(20 * time.Millisecond)
	}
	s2.mu.Lock()
	defer s2.mu.Unlock()
	got := map[qpb.ReplicaID]int{}
	for _, m := range s2.msgs {
		got[m.From]++
	}
	if got[1] == 0 {
		t.Fatal("authenticated peer could not deliver")
	}
	if got[3] != 0 || got[4] != 0 {
		t.Fatalf("unauthenticated peers delivered messages: %v", got)
	}
}

func TestMutualTLSRejectsBadInput(t *testing.T) {
	ca := newTestCA(t)
	c, k := ca.issue(t, "x")
	if _, err := MutualTLS(c, k, ca.pem, ""); err == nil {
		t.Fatal("empty server name accepted")
	}
	if _, err := MutualTLS(c, k, []byte("not a cert"), "x"); err == nil {
		t.Fatal("bad CA accepted")
	}
}
