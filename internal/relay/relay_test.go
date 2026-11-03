package relay

import (
	"bytes"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"mavlink-device-router-service/tunnel"
)

var heartbeat = []byte{0x00, 0x00, 0x00, 0x00, 0x02, 0x03, 0x81, 0x04, 0x03}

type peer struct {
	conn net.Conn
	rd   *tunnel.Reader
	done chan struct{}
}

func startPeer(t *testing.T, r *Relay, role tunnel.Role, id string) *peer {
	t.Helper()
	client, server := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = r.Serve(server)
	}()
	p := &peer{conn: client, rd: tunnel.NewReader(client), done: done}
	t.Cleanup(func() {
		_ = client.Close()
		waitDone(t, p, id)
	})
	writeMsg(t, p, tunnel.Hello{Role: role, ID: id})
	waitRegistered(t, r, id)
	return p
}

func waitDone(t *testing.T, p *peer, id string) {
	t.Helper()
	select {
	case <-p.done:
	case <-time.After(2 * time.Second):
		t.Errorf("Serve(%s) did not return", id)
	}
}

func waitRegistered(t *testing.T, r *Relay, id string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := r.connsSnapshot()[id]; ok {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("connection %q was not registered", id)
}

func writeMsg(t *testing.T, p *peer, msg tunnel.Message) {
	t.Helper()
	wire, err := tunnel.Encode(msg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.conn.Write(wire); err != nil {
		t.Fatal(err)
	}
}

func readData(t *testing.T, p *peer) tunnel.Data {
	t.Helper()
	_ = p.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	msg, err := p.rd.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	data, ok := msg.(tunnel.Data)
	if !ok {
		t.Fatalf("got %T, want DATA", msg)
	}
	return data
}

func readNone(t *testing.T, p *peer, d time.Duration) {
	t.Helper()
	_ = p.conn.SetReadDeadline(time.Now().Add(d))
	n, err := p.conn.Read(make([]byte, 1))
	_ = p.conn.SetReadDeadline(time.Time{})
	if n > 0 {
		t.Fatal("unexpected bytes on peer")
	}
	if err == nil {
		t.Fatal("unexpected message on peer")
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrClosedPipe) || errors.Is(err, net.ErrClosed) {
		return
	}
	t.Fatalf("read: %v", err)
}

func TestBidirectionalHeartbeat(t *testing.T) {
	r := New()
	sid, err := r.Bind("uav", "gcs")
	if err != nil || sid == 0 {
		t.Fatalf("Bind: sid=%d err=%v", sid, err)
	}
	dev := startPeer(t, r, tunnel.RoleDMLink, "uav")
	gcs := startPeer(t, r, tunnel.RoleGCS, "gcs")

	writeMsg(t, dev, tunnel.Data{Session: 0, Payload: heartbeat})
	got := readData(t, gcs)
	if got.Session != sid {
		t.Fatalf("gcs session = %d, want %d", got.Session, sid)
	}
	if !bytes.Equal(got.Payload, heartbeat) {
		t.Fatalf("gcs payload = %x", got.Payload)
	}

	up := []byte{0xaa, 0xbb, 0xcc}
	writeMsg(t, gcs, tunnel.Data{Session: sid, Payload: up})
	back := readData(t, dev)
	if back.Session != 0 {
		t.Fatalf("device session = %d, want 0", back.Session)
	}
	if !bytes.Equal(back.Payload, up) {
		t.Fatalf("device payload = %x", back.Payload)
	}
}

func TestHelloAndHealthNotForwarded(t *testing.T) {
	r := New()
	if _, err := r.Bind("uav", "gcs"); err != nil {
		t.Fatal(err)
	}
	dev := startPeer(t, r, tunnel.RoleDMLink, "uav")
	gcs := startPeer(t, r, tunnel.RoleGCS, "gcs")

	readNone(t, gcs, 40*time.Millisecond)
	writeMsg(t, dev, tunnel.Health{})
	readNone(t, gcs, 40*time.Millisecond)

	writeMsg(t, dev, tunnel.Data{Payload: heartbeat})
	if !bytes.Equal(readData(t, gcs).Payload, heartbeat) {
		t.Fatal("DATA after HEALTH did not arrive")
	}
}

func TestDropAfterPeerClose(t *testing.T) {
	r := New()
	if _, err := r.Bind("uav", "gcs"); err != nil {
		t.Fatal(err)
	}
	dev := startPeer(t, r, tunnel.RoleDMLink, "uav")
	gcs := startPeer(t, r, tunnel.RoleGCS, "gcs")
	writeMsg(t, dev, tunnel.Data{Payload: heartbeat})
	_ = readData(t, gcs)

	_ = gcs.conn.Close()
	waitDone(t, gcs, "gcs")

	before := r.Stats()
	writeMsg(t, dev, tunnel.Data{Payload: []byte{0x11, 0x22}})
	waitDrops(t, r, func(s Stats) bool { return s.DMLinkToGCSDrops > before.DMLinkToGCSDrops })

	gcs2 := startPeer(t, r, tunnel.RoleGCS, "gcs")
	if _, err := r.Bind("uav", "gcs"); err != nil {
		t.Fatal(err)
	}
	readNone(t, gcs2, 40*time.Millisecond)
}

func TestDeviceToGCSQueueDropsOldest(t *testing.T) {
	r := New()
	sid, err := r.Bind("uav", "gcs")
	if err != nil {
		t.Fatal(err)
	}
	r.mu.Lock()
	b := r.bindings[sid]
	for i := 0; i < maxDMLinkToGCS; i++ {
		r.enqueueLocked(b, dmLinkToGCS, []byte{byte(i)})
	}
	if len(b.d2g.payloads) != maxDMLinkToGCS {
		r.mu.Unlock()
		t.Fatalf("len = %d", len(b.d2g.payloads))
	}
	r.enqueueLocked(b, dmLinkToGCS, []byte{0xff})
	first := b.d2g.payloads[0]
	last := b.d2g.payloads[len(b.d2g.payloads)-1]
	n := len(b.d2g.payloads)
	drops := r.stats.DMLinkToGCSDrops
	r.mu.Unlock()

	if n != maxDMLinkToGCS {
		t.Fatalf("queue grew to %d", n)
	}
	if !bytes.Equal(first, []byte{1}) {
		t.Fatalf("oldest was not evicted, first=%x", first)
	}
	if !bytes.Equal(last, []byte{0xff}) {
		t.Fatalf("new frame missing, last=%x", last)
	}
	if drops != 1 {
		t.Fatalf("DMLinkToGCSDrops = %d, want 1", drops)
	}
}

func TestGCSToDeviceQueueDropsNewest(t *testing.T) {
	r := New()
	sid, err := r.Bind("uav", "gcs")
	if err != nil {
		t.Fatal(err)
	}
	r.mu.Lock()
	b := r.bindings[sid]
	for i := 0; i < maxGCSToDMLink; i++ {
		r.enqueueLocked(b, gcsToDMLink, []byte{byte(i)})
	}
	r.enqueueLocked(b, gcsToDMLink, []byte{0xff})
	first := append([]byte(nil), b.g2d.payloads[0]...)
	last := append([]byte(nil), b.g2d.payloads[len(b.g2d.payloads)-1]...)
	n := len(b.g2d.payloads)
	drops := r.stats.GCSToDMLinkDrops
	r.mu.Unlock()

	if n != maxGCSToDMLink {
		t.Fatalf("queue grew to %d", n)
	}
	if !bytes.Equal(first, []byte{0}) || !bytes.Equal(last, []byte{byte(maxGCSToDMLink - 1)}) {
		t.Fatalf("queue changed after drop-newest: first=%x last=%x", first, last)
	}
	if drops != 1 {
		t.Fatalf("GCSToDMLinkDrops = %d, want 1", drops)
	}
}

func TestTwoPairsIsolated(t *testing.T) {
	r := New()
	sid1, err := r.Bind("uav-1", "gcs-1")
	if err != nil {
		t.Fatal(err)
	}
	sid2, err := r.Bind("uav-2", "gcs-2")
	if err != nil {
		t.Fatal(err)
	}

	dev1 := startPeer(t, r, tunnel.RoleDMLink, "uav-1")
	gcs1 := startPeer(t, r, tunnel.RoleGCS, "gcs-1")
	dev2 := startPeer(t, r, tunnel.RoleDMLink, "uav-2")
	gcs2 := startPeer(t, r, tunnel.RoleGCS, "gcs-2")

	p1 := []byte("pair-one")
	p2 := []byte("pair-two")
	writeMsg(t, dev1, tunnel.Data{Payload: p1})
	writeMsg(t, dev2, tunnel.Data{Payload: p2})

	got1 := readData(t, gcs1)
	got2 := readData(t, gcs2)
	if got1.Session != sid1 || !bytes.Equal(got1.Payload, p1) {
		t.Fatalf("pair1 = session %d payload %q", got1.Session, got1.Payload)
	}
	if got2.Session != sid2 || !bytes.Equal(got2.Payload, p2) {
		t.Fatalf("pair2 = session %d payload %q", got2.Session, got2.Payload)
	}

	writeMsg(t, gcs1, tunnel.Data{Session: sid1, Payload: []byte("up-1")})
	if !bytes.Equal(readData(t, dev1).Payload, []byte("up-1")) {
		t.Fatal("pair1 uplink leaked or missing")
	}
	readNone(t, dev2, 40*time.Millisecond)
	readNone(t, gcs2, 20*time.Millisecond)
}

func TestBindRejectsZeroSessionAndBadIDs(t *testing.T) {
	r := New()
	if _, err := r.Bind("", "gcs"); !errors.Is(err, ErrInvalidBind) {
		t.Fatalf("empty dm_link: %v", err)
	}
	sid, err := r.Bind("uav", "gcs")
	if err != nil || sid == 0 {
		t.Fatalf("sid=%d err=%v", sid, err)
	}
}

func TestDATABeforeHELLOClosesUnregistered(t *testing.T) {
	r := New()
	client, server := net.Pipe()
	done := make(chan error, 1)
	go func() { done <- r.Serve(server) }()
	wire, err := tunnel.Encode(tunnel.Data{Payload: heartbeat})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = client.Write(wire)
	select {
	case err := <-done:
		if !errors.Is(err, ErrBadHello) {
			t.Fatalf("Serve: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Serve did not return")
	}
	_ = client.Close()
	if n := len(r.connsSnapshot()); n != 0 {
		t.Fatalf("registered %d conns", n)
	}
}

func (r *Relay) connsSnapshot() map[string]*endpoint {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]*endpoint, len(r.conns))
	for k, v := range r.conns {
		out[k] = v
	}
	return out
}

func waitDrops(t *testing.T, r *Relay, ok func(Stats) bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if ok(r.Stats()) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("drops not updated: %+v", r.Stats())
}
