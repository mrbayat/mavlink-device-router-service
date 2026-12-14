package router

import (
	"net"
	"sync"
	"sync/atomic"
	"time"

	"mavlink-device-router-service/mtls"
	"mavlink-device-router-service/tunnel"
)

// A peer that stops reading must not hold up the connection it is paired with:
// the goroutine that reads one side is the one that writes to the other. The
// clients give up on the router after 7 s without an answer, so a write may
// wait clearly less than that.
const defaultWriteTimeout = 3 * time.Second

type endpoint struct {
	ident             mtls.Identity
	conn              net.Conn
	wmu               sync.Mutex
	presenceSessionID string       // UUID presence session; not the tunnel uint32 session
	lastSeen          atomic.Int64 // unix nanoseconds of the last message read
	writeTimeout      time.Duration
}

func newEndpoint(ident mtls.Identity, conn net.Conn, writeTimeout time.Duration) *endpoint {
	ep := &endpoint{ident: ident, conn: conn, writeTimeout: writeTimeout}
	ep.lastSeen.Store(time.Now().UnixNano())
	return ep
}

func (ep *endpoint) deny(reason tunnel.DenyReason) {
	_ = ep.write(tunnel.SessionDeny{Reason: reason})
}

func (ep *endpoint) write(msg tunnel.Message) error {
	wire, err := tunnel.Encode(msg)
	if err != nil {
		return err
	}
	ep.wmu.Lock()
	defer ep.wmu.Unlock()
	_ = ep.conn.SetWriteDeadline(time.Now().Add(ep.writeTimeout))
	for len(wire) > 0 {
		n, err := ep.conn.Write(wire)
		if err != nil {
			// A message that was cut short leaves the stream unusable, and a
			// peer that does not take data is not there. Closing ends its
			// read loop, which detaches it like any other disconnect.
			_ = ep.conn.Close()
			return err
		}
		wire = wire[n:]
	}
	return nil
}
