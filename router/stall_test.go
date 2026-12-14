package router

import (
	"sync/atomic"
	"testing"
	"time"

	"mavlink-device-router-service/mtls"
	"mavlink-device-router-service/tunnel"
)

// A ground station that is connected but no longer reads (its PC lost power or
// network) must not hold up the device it is paired with. The router drops the
// stuck connection after the write timeout and keeps serving the device.
func TestStalledPeerDoesNotBlockItsPair(t *testing.T) {
	e := setupEnv(t, idRec{"device-a", mtls.RoleDMLink}, idRec{"gcs-a", mtls.RoleGCS})
	r := New(e.cert, e.pool)
	r.writeTimeout = 300 * time.Millisecond
	if err := r.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	r.Apply(e.file(t, [][2]string{{"device-a", "gcs-a"}}))

	gcs := dialHello(t, r, e, "gcs-a", tunnel.RoleGCS)
	dev := dialHello(t, r, e, "device-a", tunnel.RoleDMLink)
	waitConnected(t, r, "gcs-a")
	waitConnected(t, r, "device-a")
	openOK(t, gcs, "device-a")
	// From here on the ground station reads nothing.

	wire, err := tunnel.Encode(tunnel.Data{Session: 0, Payload: make([]byte, 280)})
	if err != nil {
		t.Fatal(err)
	}
	var written atomic.Int64
	stop := make(chan struct{})
	flooded := make(chan struct{})
	go func() {
		defer close(flooded)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := dev.conn.Write(wire); err != nil {
				return
			}
			written.Add(1)
		}
	}()

	// The buffers towards the ground station fill up, the router's write times
	// out, and it lets that connection go.
	deadline := time.Now().Add(20 * time.Second)
	for r.Connected("gcs-a") {
		if time.Now().After(deadline) {
			t.Fatalf("stalled ground station still attached after %d messages", written.Load())
		}
		time.Sleep(20 * time.Millisecond)
	}

	// The device was never disconnected and is served again: its messages are
	// read (and dropped, there is no session any more) and HEALTH is answered.
	if !r.Connected("device-a") {
		t.Fatal("device was disconnected because its ground station stalled")
	}
	before := written.Load()
	time.Sleep(200 * time.Millisecond)
	if written.Load() == before {
		t.Fatal("router stopped reading from the device")
	}
	close(stop)
	<-flooded
	// The device is told that its session ended, then gets its HEALTH answer.
	dev.write(t, tunnel.Health{})
	msg := dev.read(t)
	if c, ok := msg.(tunnel.Close); ok {
		if c.Reason != tunnel.CloseNormal {
			t.Fatalf("close reason = %v", c.Reason)
		}
		msg = dev.read(t)
	}
	if _, ok := msg.(tunnel.Health); !ok {
		t.Fatalf("no HEALTH answer for the device, got %#v", msg)
	}
	if got := r.Stats(); got.Sessions != 0 || got.Connections != 1 {
		t.Fatalf("after the stall: %+v", got)
	}
}
