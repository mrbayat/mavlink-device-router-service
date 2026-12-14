package router

import (
	"net"
	"sync"
	"sync/atomic"
	"time"

	"mavlink-device-router-service/mtls"
	"mavlink-device-router-service/tunnel"
)

type endpoint struct {
	ident             mtls.Identity
	conn              net.Conn
	wmu               sync.Mutex
	presenceSessionID string       // UUID presence session; not the tunnel uint32 session
	lastSeen          atomic.Int64 // unix nanoseconds of the last message read
}

func newEndpoint(ident mtls.Identity, conn net.Conn) *endpoint {
	ep := &endpoint{ident: ident, conn: conn}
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
	for len(wire) > 0 {
		n, err := ep.conn.Write(wire)
		if err != nil {
			return err
		}
		wire = wire[n:]
	}
	return nil
}
