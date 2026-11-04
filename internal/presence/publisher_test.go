package presence_test

import (
	"testing"
	"time"

	"mavlink-device-router-service/internal/presence"
	"mavlink-device-router-service/mtls"
)

func TestConnectedIsNonBlocking(t *testing.T) {
	t.Parallel()
	pub := &presence.MemoryPublisher{}
	svc := presence.New(presence.Config{
		RouterInstanceID: "router-1",
		Publisher:        pub,
	})
	start := time.Now()
	sid := svc.Connected(mtls.RoleDMLink, "ep-1")
	if sid == "" {
		t.Fatal("expected presence session")
	}
	if time.Since(start) > 500*time.Millisecond {
		t.Fatal("Connected blocked the caller")
	}
	if len(pub.Published()) != 1 {
		t.Fatalf("%+v", pub.Published())
	}
}
