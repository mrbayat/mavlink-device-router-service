package mtls

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"mavlink-device-router-service/devcert"
	"mavlink-device-router-service/tunnel"
)

const serverDNS = "router.local"

type fixture struct {
	ca      *devcert.CA
	caDir   string
	srvDir  string
	pool    *x509.CertPool
	srvCert tls.Certificate
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	caDir := t.TempDir()
	ca, err := devcert.InitCA(caDir)
	if err != nil {
		t.Fatal(err)
	}
	srvDir := t.TempDir()
	if err := ca.IssueServer(srvDir, serverDNS, devcert.LeafValidity()); err != nil {
		t.Fatal(err)
	}
	cert, err := tls.LoadX509KeyPair(filepath.Join(srvDir, "server.pem"), filepath.Join(srvDir, "server.key"))
	if err != nil {
		t.Fatal(err)
	}
	pem, err := os.ReadFile(filepath.Join(caDir, "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		t.Fatal("ca pool")
	}
	return &fixture{ca: ca, caDir: caDir, srvDir: srvDir, pool: pool, srvCert: cert}
}

func (f *fixture) client(t *testing.T, id, role string, v devcert.Validity) (dir, fp string, cert tls.Certificate) {
	t.Helper()
	dir = t.TempDir()
	fp, err := f.ca.IssueClient(dir, id, role, v)
	if err != nil {
		t.Fatal(err)
	}
	cert, err = tls.LoadX509KeyPair(filepath.Join(dir, "client.pem"), filepath.Join(dir, "client.key"))
	if err != nil {
		t.Fatal(err)
	}
	return dir, fp, cert
}

func startServer(t *testing.T, f *fixture, idents Table) *Server {
	t.Helper()
	s, err := NewServer("127.0.0.1:0", f.srvCert, f.pool, idents)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func dial(t *testing.T, addr, serverName string, root *x509.CertPool, certs []tls.Certificate) *tls.Conn {
	t.Helper()
	cfg := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: certs,
		RootCAs:      root,
		ServerName:   serverName,
	}
	c, err := tls.Dial("tcp", addr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func writeHello(t *testing.T, c net.Conn, id string, role tunnel.Role) {
	t.Helper()
	wire, err := tunnel.Encode(tunnel.Hello{Role: role, ID: id})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write(wire); err != nil {
		t.Fatal(err)
	}
}

func writeData(t *testing.T, c net.Conn, payload []byte) {
	t.Helper()
	wire, err := tunnel.Encode(tunnel.Data{Payload: payload})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write(wire); err != nil {
		t.Fatal(err)
	}
}

func waitRegistered(t *testing.T, s *Server, id string) {
	t.Helper()
	waitID(t, s, id, true, "id %q not registered")
}

func waitUnregistered(t *testing.T, s *Server, id string) {
	t.Helper()
	waitID(t, s, id, false, "id %q still registered")
}

func waitID(t *testing.T, s *Server, id string, want bool, failFmt string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		found := false
		for _, got := range s.Registered() {
			if got.ID == id {
				found = true
				break
			}
		}
		if found == want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf(failFmt, id)
}

func mustRejectTLS(t *testing.T, s *Server, cfg *tls.Config) {
	t.Helper()
	c, err := tls.Dial("tcp", s.Addr().String(), cfg)
	if err != nil {
		return
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(time.Second))
	_, werr := c.Write([]byte{1})
	_, rerr := c.Read(make([]byte, 1))
	if werr == nil && rerr == nil {
		t.Fatal("TLS client was accepted")
	}
	if n := len(s.Registered()); n != 0 {
		t.Fatalf("registered %d connections", n)
	}
}

func table(id, role, fp string) Table {
	return Table{fp: Identity{ID: id, Role: role, Fingerprint: fp}}
}

func TestAcceptedMatchingHelloStaysOpen(t *testing.T) {
	f := newFixture(t)
	_, fp, cert := f.client(t, "device-a", RoleDMLink, devcert.LeafValidity())
	s := startServer(t, f, table("device-a", RoleDMLink, fp))
	c := dial(t, s.Addr().String(), serverDNS, f.pool, []tls.Certificate{cert})
	writeHello(t, c, "device-a", tunnel.RoleDMLink)
	waitRegistered(t, s, "device-a")
	wire, err := tunnel.Encode(tunnel.Health{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write(wire); err != nil {
		t.Fatal(err)
	}
	if len(s.Registered()) != 1 {
		t.Fatal("connection was dropped")
	}
}

func TestRejectForeignCA(t *testing.T) {
	f := newFixture(t)
	other, err := devcert.InitCA(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if _, err := other.IssueClient(dir, "device-a", RoleDMLink, devcert.LeafValidity()); err != nil {
		t.Fatal(err)
	}
	cert, err := tls.LoadX509KeyPair(filepath.Join(dir, "client.pem"), filepath.Join(dir, "client.key"))
	if err != nil {
		t.Fatal(err)
	}
	s := startServer(t, f, Table{})
	mustRejectTLS(t, s, &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
		RootCAs:      f.pool,
		ServerName:   serverDNS,
	})
}

func TestRejectExpiredClient(t *testing.T) {
	f := newFixture(t)
	_, _, cert := f.client(t, "old", RoleDMLink, devcert.ExpiredValidity())
	s := startServer(t, f, Table{})
	mustRejectTLS(t, s, &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
		RootCAs:      f.pool,
		ServerName:   serverDNS,
	})
}

func TestRejectMissingClientCert(t *testing.T) {
	f := newFixture(t)
	s := startServer(t, f, Table{})
	mustRejectTLS(t, s, &tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    f.pool,
		ServerName: serverDNS,
	})
}

func TestRejectUnknownFingerprint(t *testing.T) {
	f := newFixture(t)
	_, _, cert := f.client(t, "ghost", RoleDMLink, devcert.LeafValidity())
	s := startServer(t, f, Table{})
	c := dial(t, s.Addr().String(), serverDNS, f.pool, []tls.Certificate{cert})
	writeHello(t, c, "ghost", tunnel.RoleDMLink)
	_ = c.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := c.Read(make([]byte, 1)); err == nil {
		t.Fatal("unknown fingerprint stayed open")
	}
	if n := len(s.Registered()); n != 0 {
		t.Fatalf("registered %d", n)
	}
}

func TestRejectMismatchedHello(t *testing.T) {
	f := newFixture(t)
	_, fp, cert := f.client(t, "device-a", RoleDMLink, devcert.LeafValidity())
	s := startServer(t, f, table("device-a", RoleDMLink, fp))
	c := dial(t, s.Addr().String(), serverDNS, f.pool, []tls.Certificate{cert})
	writeHello(t, c, "other", tunnel.RoleDMLink)
	_ = c.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := c.Read(make([]byte, 1)); err == nil {
		t.Fatal("mismatched HELLO stayed open")
	}
	waitUnregistered(t, s, "device-a")

	c2 := dial(t, s.Addr().String(), serverDNS, f.pool, []tls.Certificate{cert})
	writeHello(t, c2, "device-a", tunnel.RoleGCS)
	_ = c2.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := c2.Read(make([]byte, 1)); err == nil {
		t.Fatal("role mismatch stayed open")
	}
	if n := len(s.Registered()); n != 0 {
		t.Fatalf("registered %d", n)
	}
}

func TestSecondHandshakeClosesFirst(t *testing.T) {
	f := newFixture(t)
	_, fp, cert := f.client(t, "device-a", RoleDMLink, devcert.LeafValidity())
	s := startServer(t, f, table("device-a", RoleDMLink, fp))
	first := dial(t, s.Addr().String(), serverDNS, f.pool, []tls.Certificate{cert})
	writeHello(t, first, "device-a", tunnel.RoleDMLink)
	waitRegistered(t, s, "device-a")

	second := dial(t, s.Addr().String(), serverDNS, f.pool, []tls.Certificate{cert})
	writeHello(t, second, "device-a", tunnel.RoleDMLink)
	_ = first.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := first.Read(make([]byte, 1)); err == nil {
		t.Fatal("first connection stayed open")
	}
	waitRegistered(t, s, "device-a")
	if n := len(s.Registered()); n != 1 {
		t.Fatalf("registered %d", n)
	}
	wire, err := tunnel.Encode(tunnel.Health{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := second.Write(wire); err != nil {
		t.Fatal(err)
	}
}

func TestWrongServerName(t *testing.T) {
	f := newFixture(t)
	_, _, cert := f.client(t, "device-a", RoleDMLink, devcert.LeafValidity())
	s := startServer(t, f, Table{})
	_, err := tls.Dial("tcp", s.Addr().String(), &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
		RootCAs:      f.pool,
		ServerName:   "wrong.example",
	})
	if err == nil {
		t.Fatal("wrong ServerName accepted")
	}
}

func TestAcceptedClientsDoNotSeeEachOthersDATA(t *testing.T) {
	f := newFixture(t)
	_, fpA, certA := f.client(t, "device-a", RoleDMLink, devcert.LeafValidity())
	_, fpB, certB := f.client(t, "gcs-1", RoleGCS, devcert.LeafValidity())
	idents := Table{
		fpA: {ID: "device-a", Role: RoleDMLink, Fingerprint: fpA},
		fpB: {ID: "gcs-1", Role: RoleGCS, Fingerprint: fpB},
	}
	s := startServer(t, f, idents)
	a := dial(t, s.Addr().String(), serverDNS, f.pool, []tls.Certificate{certA})
	b := dial(t, s.Addr().String(), serverDNS, f.pool, []tls.Certificate{certB})
	writeHello(t, a, "device-a", tunnel.RoleDMLink)
	writeHello(t, b, "gcs-1", tunnel.RoleGCS)
	waitRegistered(t, s, "device-a")
	waitRegistered(t, s, "gcs-1")

	writeData(t, a, []byte{0xfe, 0x09, 0x00})
	_ = b.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
	n, err := b.Read(make([]byte, 8))
	if n > 0 {
		t.Fatalf("gcs saw %d bytes from dm_link DATA", n)
	}
	var netErr net.Error
	if !errors.As(err, &netErr) || !netErr.Timeout() {
		if !errors.Is(err, io.EOF) {
			t.Fatalf("err = %v, want timeout", err)
		}
		t.Fatal("connection closed instead of staying idle")
	}
}

func TestListenAllInterfacesRejected(t *testing.T) {
	_, err := NewServer("0.0.0.0:443", tls.Certificate{}, x509.NewCertPool(), Table{})
	if !errors.Is(err, ErrNotLoopback) {
		t.Fatalf("err = %v", err)
	}
}
