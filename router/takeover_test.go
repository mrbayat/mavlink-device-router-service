package router

import (
	"bytes"
	"strings"
	"sync"
	"testing"
	"time"

	"mavlink-device-router-service/mtls"
	"mavlink-device-router-service/tunnel"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func takeoverRouter(logs *syncBuffer) *Router {
	r := &Router{takeovers: make(map[string]*takeovers)}
	r.log.w = logs
	return r
}

func seenAt(id string, at time.Time) *endpoint {
	ep := &endpoint{ident: mtls.Identity{ID: id, Role: mtls.RoleGCS}}
	ep.lastSeen.Store(at.UnixNano())
	return ep
}

func reports(logs *syncBuffer) int {
	return strings.Count(logs.String(), "event=duplicate_identity")
}

func TestTakeoverOfLiveConnectionsIsReportedOncePerWindow(t *testing.T) {
	logs := &syncBuffer{}
	r := takeoverRouter(logs)
	now := time.Unix(1_700_000_000, 0)

	for i := 0; i < takeoverLimit-1; i++ {
		r.noteTakeoverLocked(seenAt("gcs-a", now), now)
		now = now.Add(time.Second)
	}
	if n := reports(logs); n != 0 {
		t.Fatalf("reported after %d takeovers:\n%s", takeoverLimit-1, logs.String())
	}
	for i := 0; i < 20; i++ {
		r.noteTakeoverLocked(seenAt("gcs-a", now), now)
		now = now.Add(time.Second)
	}
	if n := reports(logs); n != 1 {
		t.Fatalf("reports in one window = %d, want 1:\n%s", n, logs.String())
	}
	if !strings.Contains(logs.String(), "id=gcs-a role="+mtls.RoleGCS) {
		t.Fatalf("report does not name the identity:\n%s", logs.String())
	}

	// Still going on a window later: say so again.
	now = now.Add(takeoverWindow)
	for i := 0; i < takeoverLimit; i++ {
		r.noteTakeoverLocked(seenAt("gcs-a", now), now)
		now = now.Add(time.Second)
	}
	if n := reports(logs); n != 2 {
		t.Fatalf("reports after a second window = %d, want 2:\n%s", n, logs.String())
	}
}

// A device that comes back over a dead link replaces a connection that has
// been silent for a while. That is a normal reconnect, however often it happens.
func TestTakeoverOfSilentConnectionIsNotCounted(t *testing.T) {
	logs := &syncBuffer{}
	r := takeoverRouter(logs)
	now := time.Unix(1_700_000_000, 0)
	for i := 0; i < 10; i++ {
		r.noteTakeoverLocked(seenAt("device-a", now.Add(-takeoverLive-time.Second)), now)
		now = now.Add(2 * time.Second)
	}
	if n := reports(logs); n != 0 {
		t.Fatalf("silent reconnects reported:\n%s", logs.String())
	}
}

func TestTakeoversAreCountedPerIdentity(t *testing.T) {
	logs := &syncBuffer{}
	r := takeoverRouter(logs)
	now := time.Unix(1_700_000_000, 0)
	for i := 0; i < takeoverLimit-1; i++ {
		r.noteTakeoverLocked(seenAt("gcs-a", now), now)
		r.noteTakeoverLocked(seenAt("gcs-b", now), now)
	}
	if n := reports(logs); n != 0 {
		t.Fatalf("two identities were counted together:\n%s", logs.String())
	}
}

// Two machines with one identity, through the real accept path.
func TestDuplicateIdentityIsReported(t *testing.T) {
	e := setupEnv(t, idRec{"gcs-a", mtls.RoleGCS})
	logs := &syncBuffer{}
	r := New(e.cert, e.pool, WithLog(logs))
	if err := r.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	r.Apply(e.file(t, nil))

	for i := 0; i <= takeoverLimit; i++ {
		c := dialHello(t, r, e, "gcs-a", tunnel.RoleGCS)
		// HEALTH is echoed, so the read proves this connection is the attached one.
		c.write(t, tunnel.Health{})
		if _, ok := c.read(t).(tunnel.Health); !ok {
			t.Fatal("no health echo")
		}
	}
	if n := reports(logs); n != 1 {
		t.Fatalf("reports = %d, want 1:\n%s", n, logs.String())
	}
	if !r.Connected("gcs-a") {
		t.Fatal("the newest connection must stay attached")
	}
}

// One reconnect, even of a live connection, is not a duplicate.
func TestSingleReconnectIsNotReported(t *testing.T) {
	e := setupEnv(t, idRec{"device-a", mtls.RoleDMLink})
	logs := &syncBuffer{}
	r := New(e.cert, e.pool, WithLog(logs))
	if err := r.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	r.Apply(e.file(t, nil))

	for i := 0; i < 2; i++ {
		c := dialHello(t, r, e, "device-a", tunnel.RoleDMLink)
		c.write(t, tunnel.Health{})
		if _, ok := c.read(t).(tunnel.Health); !ok {
			t.Fatal("no health echo")
		}
	}
	if n := reports(logs); n != 0 {
		t.Fatalf("a single reconnect was reported:\n%s", logs.String())
	}
}
