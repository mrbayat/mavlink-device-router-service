package router

import (
	"context"
	"sync"
	"testing"
	"time"

	"mavlink-device-router-service/internal/presence"
	"mavlink-device-router-service/mtls"
	"mavlink-device-router-service/tunnel"
)

type recordPresence struct {
	mu           sync.Mutex
	connected    []string
	disconnected []string
	reasons      []string
	touches      int
}

func (p *recordPresence) Connected(role, endpointID string) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.connected = append(p.connected, role+":"+endpointID)
	return "ps-" + endpointID
}

func (p *recordPresence) Disconnected(presenceSessionID, reason string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.disconnected = append(p.disconnected, presenceSessionID)
	p.reasons = append(p.reasons, reason)
}

func (p *recordPresence) Touch(string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.touches++
}

func (p *recordPresence) Shutdown(context.Context) {}

func (p *recordPresence) snapshot() (connected, disconnected []string, touches int, reasons []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.connected...), append([]string(nil), p.disconnected...), p.touches, append([]string(nil), p.reasons...)
}

func TestPresence_NoEventWithoutPolicy(t *testing.T) {
	e := setupEnv(t, idRec{"device-a", mtls.RoleDMLink})
	hook := &recordPresence{}
	r := New(e.cert, e.pool, WithPresence(hook))
	if err := r.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	_ = dialHello(t, r, e, "device-a", tunnel.RoleDMLink)
	time.Sleep(20 * time.Millisecond)
	connected, _, _, _ := hook.snapshot()
	if len(connected) != 0 {
		t.Fatalf("presence without policy: %v", connected)
	}
}

func TestPresence_ConnectedHealthDataDetach(t *testing.T) {
	e := setupEnv(t,
		idRec{"device-a", mtls.RoleDMLink},
		idRec{"gcs-a", mtls.RoleGCS},
	)
	hook := &recordPresence{}
	r := New(e.cert, e.pool, WithPresence(hook))
	if err := r.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	r.Apply(e.file(t, [][2]string{{"device-a", "gcs-a"}}))

	dev := dialHello(t, r, e, "device-a", tunnel.RoleDMLink)
	gcs := dialHello(t, r, e, "gcs-a", tunnel.RoleGCS)
	time.Sleep(20 * time.Millisecond)
	connected, _, touches, _ := hook.snapshot()
	if len(connected) != 2 {
		t.Fatalf("connected=%v", connected)
	}
	if touches != 0 {
		t.Fatalf("touches before activity=%d", touches)
	}

	dev.write(t, tunnel.Health{})
	_ = dev.read(t).(tunnel.Health)
	sid := openOK(t, gcs, "device-a")
	dev.write(t, tunnel.Data{Payload: []byte{1}})
	got := gcs.read(t).(tunnel.Data)
	if got.Session != sid {
		t.Fatalf("data session=%d want=%d", got.Session, sid)
	}
	time.Sleep(20 * time.Millisecond)
	connected, _, touches, _ = hook.snapshot()
	if touches < 2 {
		t.Fatalf("expected health+data touch, got %d", touches)
	}
	if len(connected) != 2 {
		t.Fatalf("activity must not create presence connect events: %v", connected)
	}

	_ = dev.conn.Close()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		_, disconnected, _, reasons := hook.snapshot()
		if len(disconnected) >= 1 {
			if reasons[0] != presence.ReasonDetach {
				t.Fatalf("reason=%v", reasons)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("expected detach presence")
}

func TestPresence_ReconnectSuperseded(t *testing.T) {
	e := setupEnv(t, idRec{"device-a", mtls.RoleDMLink})
	pub := &presence.MemoryPublisher{}
	svc := presence.New(presence.Config{
		RouterInstanceID: "router-test",
		Publisher:        pub,
	})
	svc.Start()
	t.Cleanup(func() { svc.Shutdown(context.Background()) })

	r := New(e.cert, e.pool, WithPresence(svc))
	if err := r.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	r.Apply(e.file(t, nil))

	first := dialHello(t, r, e, "device-a", tunnel.RoleDMLink)
	time.Sleep(20 * time.Millisecond)
	_ = dialHello(t, r, e, "device-a", tunnel.RoleDMLink)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		events := pub.Published()
		var connected int
		var superseded int
		var detach int
		for _, ev := range events {
			switch {
			case ev.EventType == presence.EventConnected:
				connected++
			case ev.EventType == presence.EventDisconnected && ev.Reason == presence.ReasonSuperseded:
				superseded++
			case ev.EventType == presence.EventDisconnected && ev.Reason == presence.ReasonDetach:
				detach++
			}
		}
		if connected >= 2 && superseded >= 1 {
			if detach != 0 {
				t.Fatalf("reconnect must not emit detach for replaced session: events=%v", events)
			}
			_ = first.conn.Close()
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("expected connected×2 and superseded; got %v", pub.Published())
}
