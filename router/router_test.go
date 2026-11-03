package router

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"mavlink-device-router-service/devcert"
	"mavlink-device-router-service/mtls"
	"mavlink-device-router-service/tunnel"
)

const serverDNS = "router.local"

type idRec struct{ id, role string }

type env struct {
	ca     *devcert.CA
	pool   *x509.CertPool
	cert   tls.Certificate
	dir    string
	caFile string
	crt    string
	key    string
	fps    map[string]string
	certs  map[string]tls.Certificate
	roles  map[string]string
}

func setupEnv(t *testing.T, ids ...idRec) *env {
	t.Helper()
	dir := t.TempDir()
	ca, err := devcert.InitCA(filepath.Join(dir, "ca"))
	if err != nil {
		t.Fatal(err)
	}
	srv := filepath.Join(dir, "server")
	if err := ca.IssueServer(srv, serverDNS, devcert.LeafValidity()); err != nil {
		t.Fatal(err)
	}
	cert, err := tls.LoadX509KeyPair(filepath.Join(srv, "server.pem"), filepath.Join(srv, "server.key"))
	if err != nil {
		t.Fatal(err)
	}
	pem, err := os.ReadFile(filepath.Join(dir, "ca", "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		t.Fatal("ca")
	}
	e := &env{
		ca: ca, pool: pool, cert: cert, dir: dir,
		caFile: filepath.Join(dir, "ca", "ca.pem"),
		crt:    filepath.Join(srv, "server.pem"),
		key:    filepath.Join(srv, "server.key"),
		fps:    map[string]string{},
		certs:  map[string]tls.Certificate{},
		roles:  map[string]string{},
	}
	for _, rec := range ids {
		out := filepath.Join(dir, rec.id)
		fp, err := ca.IssueClient(out, rec.id, rec.role, devcert.LeafValidity())
		if err != nil {
			t.Fatal(err)
		}
		c, err := tls.LoadX509KeyPair(filepath.Join(out, "client.pem"), filepath.Join(out, "client.key"))
		if err != nil {
			t.Fatal(err)
		}
		e.fps[rec.id] = fp
		e.certs[rec.id] = c
		e.roles[rec.id] = rec.role
	}
	return e
}

func (e *env) start(t *testing.T, apply bool, grants [][2]string) *Router {
	t.Helper()
	r := New(e.cert, e.pool)
	if err := r.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	if apply {
		r.Apply(e.file(t, grants))
	}
	return r
}

func (e *env) file(t *testing.T, grants [][2]string) *File {
	t.Helper()
	dir := t.TempDir()
	return e.writeFiles(t, filepath.Join(dir, "identities.yaml"), filepath.Join(dir, "grants.yaml"), grants)
}

func (e *env) writeFiles(t *testing.T, identitiesPath, grantsPath string, grants [][2]string) *File {
	t.Helper()
	var idents string
	idents += "identities:\n"
	for id, fp := range e.fps {
		idents += fmt.Sprintf("  - id: %s\n    role: %s\n    fingerprint: %s\n", id, e.roles[id], fp)
	}
	var gbody string
	gbody += "grants:\n"
	if len(grants) == 0 {
		gbody += "  []\n"
	}
	for _, g := range grants {
		gbody += fmt.Sprintf("  - dm_link: %s\n    gcs: %s\n    mode: full-duplex\n", g[0], g[1])
	}
	if err := os.WriteFile(identitiesPath, []byte(idents), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(grantsPath, []byte(gbody), 0o644); err != nil {
		t.Fatal(err)
	}
	f, err := LoadFiles(identitiesPath, grantsPath)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

type client struct {
	conn net.Conn
	rd   *tunnel.Reader
}

func dialHello(t *testing.T, r *Router, e *env, id string, role tunnel.Role) *client {
	t.Helper()
	c, err := tls.Dial("tcp", r.Addr().String(), &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{e.certs[id]},
		RootCAs:      e.pool,
		ServerName:   serverDNS,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	writeMsg(t, c, tunnel.Hello{Role: role, ID: id})
	cl := &client{conn: c, rd: tunnel.NewReader(c)}
	waitConnected(t, r, id)
	return cl
}

func writeMsg(t *testing.T, c net.Conn, msg tunnel.Message) {
	t.Helper()
	wire, err := tunnel.Encode(msg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write(wire); err != nil {
		t.Fatal(err)
	}
}

func (c *client) write(t *testing.T, msg tunnel.Message) {
	t.Helper()
	writeMsg(t, c.conn, msg)
}

func (c *client) read(t *testing.T) tunnel.Message {
	t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	msg, err := c.rd.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	return msg
}

func (c *client) readNone(t *testing.T, d time.Duration) {
	t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(d))
	n, err := c.conn.Read(make([]byte, 1))
	_ = c.conn.SetReadDeadline(time.Time{})
	if n > 0 {
		t.Fatal("unexpected bytes")
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return
	}
	t.Fatalf("read: %v", err)
}

func waitConnected(t *testing.T, r *Router, id string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if r.Connected(id) {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("%s not connected", id)
}

func openOK(t *testing.T, gcs *client, dmLinkID string) uint32 {
	t.Helper()
	gcs.write(t, tunnel.OpenSession{DMLinkID: dmLinkID})
	msg := gcs.read(t)
	ok, good := msg.(tunnel.SessionOK)
	if !good || ok.Session == 0 || ok.DMLinkID != dmLinkID {
		t.Fatalf("SESSION_OK = %#v", msg)
	}
	return ok.Session
}

func openDeny(t *testing.T, gcs *client, dmLinkID string, want tunnel.DenyReason) {
	t.Helper()
	gcs.write(t, tunnel.OpenSession{DMLinkID: dmLinkID})
	msg := gcs.read(t)
	deny, good := msg.(tunnel.SessionDeny)
	if !good || deny.Reason != want {
		t.Fatalf("deny = %#v, want %d", msg, want)
	}
}

func TestFullDuplexPayload(t *testing.T) {
	e := setupEnv(t,
		idRec{"device-a", mtls.RoleDMLink},
		idRec{"gcs-a", mtls.RoleGCS},
	)
	r := e.start(t, true, [][2]string{{"device-a", "gcs-a"}})
	dev := dialHello(t, r, e, "device-a", tunnel.RoleDMLink)
	gcs := dialHello(t, r, e, "gcs-a", tunnel.RoleGCS)
	sid := openOK(t, gcs, "device-a")

	down := []byte{0xfe, 0x09, 0x00, 0x01}
	dev.write(t, tunnel.Data{Session: 0, Payload: down})
	got := gcs.read(t).(tunnel.Data)
	if got.Session != sid || string(got.Payload) != string(down) {
		t.Fatalf("down = %#v", got)
	}

	up := []byte{0xfd, 0xaa, 0xbb}
	gcs.write(t, tunnel.Data{Session: sid, Payload: up})
	back := dev.read(t).(tunnel.Data)
	if back.Session != 0 || string(back.Payload) != string(up) {
		t.Fatalf("up = %#v", back)
	}
}

func TestUnauthorizedGCSSeesNoDeviceBytes(t *testing.T) {
	e := setupEnv(t,
		idRec{"device-a", mtls.RoleDMLink},
		idRec{"gcs-a", mtls.RoleGCS},
		idRec{"gcs-b", mtls.RoleGCS},
	)
	r := e.start(t, true, [][2]string{{"device-a", "gcs-a"}})
	dev := dialHello(t, r, e, "device-a", tunnel.RoleDMLink)
	gcsA := dialHello(t, r, e, "gcs-a", tunnel.RoleGCS)
	gcsB := dialHello(t, r, e, "gcs-b", tunnel.RoleGCS)
	openOK(t, gcsA, "device-a")
	openDeny(t, gcsB, "device-a", tunnel.DenyUnauthorized)
	dev.write(t, tunnel.Data{Payload: []byte("secret")})
	_ = gcsA.read(t).(tunnel.Data)
	gcsB.readNone(t, 40*time.Millisecond)
}

func TestTwoPairsIsolated(t *testing.T) {
	e := setupEnv(t,
		idRec{"device-a", mtls.RoleDMLink},
		idRec{"device-b", mtls.RoleDMLink},
		idRec{"gcs-a", mtls.RoleGCS},
		idRec{"gcs-b", mtls.RoleGCS},
	)
	r := e.start(t, true, [][2]string{{"device-a", "gcs-a"}, {"device-b", "gcs-b"}})
	d1 := dialHello(t, r, e, "device-a", tunnel.RoleDMLink)
	d2 := dialHello(t, r, e, "device-b", tunnel.RoleDMLink)
	g1 := dialHello(t, r, e, "gcs-a", tunnel.RoleGCS)
	g2 := dialHello(t, r, e, "gcs-b", tunnel.RoleGCS)
	s1 := openOK(t, g1, "device-a")
	s2 := openOK(t, g2, "device-b")
	d1.write(t, tunnel.Data{Payload: []byte("one")})
	d2.write(t, tunnel.Data{Payload: []byte("two")})
	a := g1.read(t).(tunnel.Data)
	b := g2.read(t).(tunnel.Data)
	if a.Session != s1 || string(a.Payload) != "one" {
		t.Fatalf("pair1 %#v", a)
	}
	if b.Session != s2 || string(b.Payload) != "two" {
		t.Fatalf("pair2 %#v", b)
	}
	g2.readNone(t, 30*time.Millisecond)
}

func TestDeviceOffline(t *testing.T) {
	e := setupEnv(t,
		idRec{"device-a", mtls.RoleDMLink},
		idRec{"gcs-a", mtls.RoleGCS},
	)
	r := e.start(t, true, [][2]string{{"device-a", "gcs-a"}})
	gcs := dialHello(t, r, e, "gcs-a", tunnel.RoleGCS)
	openDeny(t, gcs, "device-a", tunnel.DenyDMLinkOffline)
}

func TestPolicyUnavailableBeforeApply(t *testing.T) {
	e := setupEnv(t,
		idRec{"device-a", mtls.RoleDMLink},
		idRec{"gcs-a", mtls.RoleGCS},
	)
	r := e.start(t, false, nil)
	gcs := dialHello(t, r, e, "gcs-a", tunnel.RoleGCS)
	openDeny(t, gcs, "device-a", tunnel.DenyPolicyUnavailable)
}

func TestZeroGrantsUnauthorized(t *testing.T) {
	e := setupEnv(t,
		idRec{"device-a", mtls.RoleDMLink},
		idRec{"gcs-a", mtls.RoleGCS},
	)
	r := e.start(t, true, nil)
	_ = dialHello(t, r, e, "device-a", tunnel.RoleDMLink)
	gcs := dialHello(t, r, e, "gcs-a", tunnel.RoleGCS)
	openDeny(t, gcs, "device-a", tunnel.DenyUnauthorized)
}

func TestReloadBrokenYAMLKeepsPolicy(t *testing.T) {
	e := setupEnv(t,
		idRec{"device-a", mtls.RoleDMLink},
		idRec{"gcs-a", mtls.RoleGCS},
	)
	dir := t.TempDir()
	idents := filepath.Join(dir, "identities.yaml")
	grants := filepath.Join(dir, "grants.yaml")
	e.writeFiles(t, idents, grants, [][2]string{{"device-a", "gcs-a"}})
	r := e.start(t, false, nil)
	if err := r.Reload(idents, grants); err != nil {
		t.Fatal(err)
	}
	_ = dialHello(t, r, e, "device-a", tunnel.RoleDMLink)
	gcs := dialHello(t, r, e, "gcs-a", tunnel.RoleGCS)
	if err := os.WriteFile(grants, []byte("not: [ yaml"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := r.Reload(idents, grants); err == nil {
		t.Fatal("broken yaml succeeded")
	}
	openOK(t, gcs, "device-a")
}

func TestReloadRemovedGrantRevokesSession(t *testing.T) {
	e := setupEnv(t,
		idRec{"device-a", mtls.RoleDMLink},
		idRec{"gcs-a", mtls.RoleGCS},
	)
	dir := t.TempDir()
	idents := filepath.Join(dir, "identities.yaml")
	grants := filepath.Join(dir, "grants.yaml")
	e.writeFiles(t, idents, grants, [][2]string{{"device-a", "gcs-a"}})
	r := e.start(t, false, nil)
	if err := r.Reload(idents, grants); err != nil {
		t.Fatal(err)
	}
	dev := dialHello(t, r, e, "device-a", tunnel.RoleDMLink)
	gcs := dialHello(t, r, e, "gcs-a", tunnel.RoleGCS)
	openOK(t, gcs, "device-a")

	e.writeFiles(t, idents, grants, nil)
	if err := r.Reload(idents, grants); err != nil {
		t.Fatal(err)
	}
	msg := gcs.read(t)
	cl, ok := msg.(tunnel.Close)
	if !ok || cl.Reason != tunnel.CloseRevoked {
		t.Fatalf("close = %#v", msg)
	}
	dev.write(t, tunnel.Data{Payload: []byte("late")})
	gcs.readNone(t, 40*time.Millisecond)
	dev.write(t, tunnel.Health{})
	if !r.Connected("device-a") {
		t.Fatal("dm_link connection was closed")
	}
	openDeny(t, gcs, "device-a", tunnel.DenyUnauthorized)
}

func TestUnknownCertAndMismatchedHello(t *testing.T) {
	e := setupEnv(t,
		idRec{"device-a", mtls.RoleDMLink},
		idRec{"gcs-a", mtls.RoleGCS},
	)
	ghostOut := filepath.Join(e.dir, "ghost")
	if _, err := e.ca.IssueClient(ghostOut, "ghost", mtls.RoleDMLink, devcert.LeafValidity()); err != nil {
		t.Fatal(err)
	}
	ghost, err := tls.LoadX509KeyPair(filepath.Join(ghostOut, "client.pem"), filepath.Join(ghostOut, "client.key"))
	if err != nil {
		t.Fatal(err)
	}
	r := e.start(t, true, [][2]string{{"device-a", "gcs-a"}})

	c, err := tls.Dial("tcp", r.Addr().String(), &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{ghost},
		RootCAs:      e.pool,
		ServerName:   serverDNS,
	})
	if err != nil {
		t.Fatal(err)
	}
	writeMsg(t, c, tunnel.Hello{Role: tunnel.RoleDMLink, ID: "ghost"})
	_ = c.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := c.Read(make([]byte, 1)); err == nil {
		t.Fatal("unknown cert stayed open")
	}
	_ = c.Close()
	if r.Connected("ghost") {
		t.Fatal("ghost registered")
	}

	bad, err := tls.Dial("tcp", r.Addr().String(), &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{e.certs["device-a"]},
		RootCAs:      e.pool,
		ServerName:   serverDNS,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bad.Close() })
	writeMsg(t, bad, tunnel.Hello{Role: tunnel.RoleGCS, ID: "device-a"})
	_ = bad.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := bad.Read(make([]byte, 1)); err == nil {
		t.Fatal("mismatched HELLO stayed open")
	}
	if r.Connected("device-a") {
		t.Fatal("mismatched HELLO registered")
	}
}

func TestDeviceDisconnectSendsCloseToGCS(t *testing.T) {
	e := setupEnv(t,
		idRec{"device-a", mtls.RoleDMLink},
		idRec{"gcs-a", mtls.RoleGCS},
	)
	r := e.start(t, true, [][2]string{{"device-a", "gcs-a"}})
	dev := dialHello(t, r, e, "device-a", tunnel.RoleDMLink)
	gcs := dialHello(t, r, e, "gcs-a", tunnel.RoleGCS)
	sid := openOK(t, gcs, "device-a")

	_ = dev.conn.Close()
	msg := gcs.read(t)
	cl, ok := msg.(tunnel.Close)
	if !ok || cl.Reason != tunnel.CloseNormal {
		t.Fatalf("close = %#v", msg)
	}
	if r.Stats().Sessions != 0 {
		t.Fatalf("sessions=%d", r.Stats().Sessions)
	}

	dev2 := dialHello(t, r, e, "device-a", tunnel.RoleDMLink)
	sid2 := openOK(t, gcs, "device-a")
	if sid2 == 0 {
		t.Fatal("expected new session")
	}
	_ = sid
	down := []byte{0xfe, 0x01}
	dev2.write(t, tunnel.Data{Payload: down})
	got := gcs.read(t)
	data, ok := got.(tunnel.Data)
	if !ok || !bytes.Equal(data.Payload, down) || data.Session != sid2 {
		t.Fatalf("downlink = %#v", got)
	}
}

func TestDeviceDATAWithoutSessionKeepsConnection(t *testing.T) {
	e := setupEnv(t,
		idRec{"device-a", mtls.RoleDMLink},
		idRec{"gcs-a", mtls.RoleGCS},
	)
	r := e.start(t, true, [][2]string{{"device-a", "gcs-a"}})
	dev := dialHello(t, r, e, "device-a", tunnel.RoleDMLink)
	gcs := dialHello(t, r, e, "gcs-a", tunnel.RoleGCS)
	dev.write(t, tunnel.Data{Payload: []byte("early")})
	gcs.readNone(t, 40*time.Millisecond)
	if !r.Connected("device-a") {
		t.Fatal("dm_link dropped")
	}
}

func TestHealthEchoesToSenderNotPeer(t *testing.T) {
	e := setupEnv(t,
		idRec{"device-a", mtls.RoleDMLink},
		idRec{"gcs-a", mtls.RoleGCS},
	)
	r := e.start(t, true, [][2]string{{"device-a", "gcs-a"}})
	dev := dialHello(t, r, e, "device-a", tunnel.RoleDMLink)
	gcs := dialHello(t, r, e, "gcs-a", tunnel.RoleGCS)

	dev.write(t, tunnel.Health{})
	msg := dev.read(t)
	if _, ok := msg.(tunnel.Health); !ok {
		t.Fatalf("echo = %#v", msg)
	}
	gcs.readNone(t, 40*time.Millisecond)
	if !r.Connected("device-a") {
		t.Fatal("dm_link dropped")
	}
}

func TestExampleConfigShape(t *testing.T) {
	// package dir is router/; config.local.yaml lives at ../config
	t.Setenv("APP_ENV", "local")
	t.Setenv("POSTGRES_HOST", "127.0.0.1")
	t.Setenv("POSTGRES_PORT", "5432")
	t.Setenv("POSTGRES_USER", "dev")
	t.Setenv("POSTGRES_PASSWORD", "dev")
	t.Setenv("KAFKA_BROKERS", "127.0.0.1:9092")
	settings, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if settings.Listen == "" || !settings.Kafka.Enabled || !settings.Postgres.Enabled {
		t.Fatalf("example = listen %q kafka=%t postgres=%t", settings.Listen, settings.Kafka.Enabled, settings.Postgres.Enabled)
	}
	if settings.Kafka.PolicyTopic != "mavlink.router.policy.events" || settings.Kafka.GroupID == "" {
		t.Fatalf("kafka topic=%q group=%q", settings.Kafka.PolicyTopic, settings.Kafka.GroupID)
	}
}

func TestDevelopConfigShape(t *testing.T) {
	t.Setenv("APP_ENV", "develop")
	t.Setenv("POSTGRES_HOST", "127.0.0.1")
	t.Setenv("POSTGRES_PORT", "5432")
	t.Setenv("POSTGRES_USER", "dev")
	t.Setenv("POSTGRES_PASSWORD", "dev")
	t.Setenv("KAFKA_BROKERS", "127.0.0.1:9092")
	settings, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if settings.Environment != "develop" || settings.Listen != "0.0.0.0:5761" {
		t.Fatalf("develop = env %q listen %q", settings.Environment, settings.Listen)
	}
	if !settings.Kafka.Enabled || !settings.Postgres.Enabled {
		t.Fatalf("kafka=%t postgres=%t", settings.Kafka.Enabled, settings.Postgres.Enabled)
	}
}
