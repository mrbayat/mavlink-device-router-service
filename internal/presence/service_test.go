package presence_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"mavlink-device-router-service/internal/presence"
	"mavlink-device-router-service/mtls"
)

type memStore struct {
	mu      sync.Mutex
	put     int
	refresh int
	del     int
	fail    error
	keys    map[string]struct{}
}

func newMemStore() *memStore {
	return &memStore{keys: make(map[string]struct{})}
}

func (m *memStore) Put(_ context.Context, endpointType, endpointID, sessionID, _ string, _ time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		return m.fail
	}
	m.put++
	m.keys[endpointType+":"+endpointID+":"+sessionID] = struct{}{}
	return nil
}

func (m *memStore) Refresh(_ context.Context, endpointType, endpointID, sessionID, _ string, _ time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		return m.fail
	}
	m.refresh++
	m.keys[endpointType+":"+endpointID+":"+sessionID] = struct{}{}
	return nil
}

func (m *memStore) Delete(_ context.Context, endpointType, endpointID, sessionID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		return m.fail
	}
	m.del++
	delete(m.keys, endpointType+":"+endpointID+":"+sessionID)
	return nil
}

func (m *memStore) RefreshRouter(context.Context, string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.fail
}

func newSvc(t *testing.T, store presence.Store, pub *presence.MemoryPublisher) *presence.Service {
	t.Helper()
	if store == nil {
		store = newMemStore()
	}
	if pub == nil {
		pub = &presence.MemoryPublisher{}
	}
	svc := presence.New(presence.Config{
		RouterInstanceID: "router-1",
		Store:            store,
		Publisher:        pub,
	})
	t.Cleanup(func() { svc.Shutdown(context.Background()) })
	return svc
}

func TestConnectedEmitsFullEvent(t *testing.T) {
	t.Parallel()
	pub := &presence.MemoryPublisher{}
	svc := newSvc(t, nil, pub)
	sid := svc.Connected(mtls.RoleDMLink, "ep-1")
	if sid == "" {
		t.Fatal("expected presence session")
	}
	evs := pub.Published()
	if len(evs) != 1 {
		t.Fatalf("events=%d", len(evs))
	}
	ev := evs[0]
	if ev.EventType != presence.EventConnected || ev.SessionID != sid || ev.EndpointType != presence.TypeDMLink || ev.EndpointID != "ep-1" {
		t.Fatalf("%+v", ev)
	}
	if ev.EventID == "" || ev.RouterInstanceID != "router-1" || ev.At == "" || ev.Reason != "" {
		t.Fatalf("%+v", ev)
	}
	if _, err := time.Parse(time.RFC3339, ev.At); err != nil {
		t.Fatal(err)
	}
}

func TestUnknownRoleNoEvent(t *testing.T) {
	t.Parallel()
	pub := &presence.MemoryPublisher{}
	svc := newSvc(t, nil, pub)
	if sid := svc.Connected("router", "ep-1"); sid != "" {
		t.Fatal(sid)
	}
	if len(pub.Published()) != 0 {
		t.Fatal(pub.Published())
	}
}

func TestTouchDoesNotEmit(t *testing.T) {
	t.Parallel()
	pub := &presence.MemoryPublisher{}
	svc := newSvc(t, nil, pub)
	sid := svc.Connected(mtls.RoleGCS, "gcs-1")
	for i := 0; i < 5; i++ {
		svc.Touch(sid)
	}
	if len(pub.Published()) != 1 || pub.Published()[0].EventType != presence.EventConnected {
		t.Fatalf("%+v", pub.Published())
	}
}

func TestDetachEmitsOnce(t *testing.T) {
	t.Parallel()
	pub := &presence.MemoryPublisher{}
	svc := newSvc(t, nil, pub)
	sid := svc.Connected(mtls.RoleDMLink, "ep-1")
	svc.Disconnected(sid, presence.ReasonDetach)
	svc.Disconnected(sid, presence.ReasonDetach)
	evs := pub.Published()
	if len(evs) != 2 {
		t.Fatalf("events=%d %+v", len(evs), evs)
	}
	if evs[1].EventType != presence.EventDisconnected || evs[1].Reason != presence.ReasonDetach || evs[1].SessionID != sid {
		t.Fatalf("%+v", evs[1])
	}
	if svc.ActiveCount() != 0 {
		t.Fatal(svc.ActiveCount())
	}
}

func TestSupersededThenConnected(t *testing.T) {
	t.Parallel()
	pub := &presence.MemoryPublisher{}
	svc := newSvc(t, nil, pub)
	old := svc.Connected(mtls.RoleDMLink, "ep-1")
	neu := svc.Connected(mtls.RoleDMLink, "ep-1")
	if old == "" || neu == "" || old == neu {
		t.Fatalf("old=%s new=%s", old, neu)
	}
	if svc.ActiveCount() != 1 {
		t.Fatal(svc.ActiveCount())
	}
	evs := pub.Published()
	if len(evs) != 3 {
		t.Fatalf("events=%d %+v", len(evs), evs)
	}
	if evs[0].EventType != presence.EventConnected || evs[0].SessionID != old {
		t.Fatalf("%+v", evs[0])
	}
	if evs[1].EventType != presence.EventDisconnected || evs[1].Reason != presence.ReasonSuperseded || evs[1].SessionID != old {
		t.Fatalf("%+v", evs[1])
	}
	if evs[2].EventType != presence.EventConnected || evs[2].SessionID != neu {
		t.Fatalf("%+v", evs[2])
	}
	svc.Disconnected(old, presence.ReasonDetach)
	if len(pub.Published()) != 3 {
		t.Fatalf("duplicate disconnect: %+v", pub.Published())
	}
}

func TestRedisFailureDoesNotBlock(t *testing.T) {
	t.Parallel()
	store := newMemStore()
	store.fail = errors.New("redis down")
	pub := &presence.MemoryPublisher{}
	svc := newSvc(t, store, pub)
	sid := svc.Connected(mtls.RoleDMLink, "ep-1")
	if sid == "" {
		t.Fatal("connected must succeed without redis")
	}
	svc.Disconnected(sid, presence.ReasonDetach)
	if len(pub.Published()) != 2 {
		t.Fatalf("%+v", pub.Published())
	}
}

func TestShutdownRouterReason(t *testing.T) {
	t.Parallel()
	pub := &presence.MemoryPublisher{}
	svc := presence.New(presence.Config{
		RouterInstanceID: "router-1",
		Store:            newMemStore(),
		Publisher:        pub,
	})
	svc.Start()
	a := svc.Connected(mtls.RoleDMLink, "ep-a")
	b := svc.Connected(mtls.RoleGCS, "ep-b")
	svc.Shutdown(context.Background())
	evs := pub.Published()
	var downs int
	for _, ev := range evs {
		if ev.EventType == presence.EventDisconnected {
			downs++
			if ev.Reason != presence.ReasonRouterShutdown {
				t.Fatalf("%+v", ev)
			}
			if ev.SessionID != a && ev.SessionID != b {
				t.Fatalf("%+v", ev)
			}
		}
	}
	if downs != 2 {
		t.Fatalf("disconnects=%d %+v", downs, evs)
	}
	svc.Shutdown(context.Background())
}

func TestKafkaKey(t *testing.T) {
	t.Parallel()
	if got := presence.KafkaKey(presence.TypeDMLink, "x"); got != "dm_link:x" {
		t.Fatal(got)
	}
}
