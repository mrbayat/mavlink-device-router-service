package relay

import (
	"net"
	"sync"

	"mavlink-device-router-service/tunnel"
)

type endpoint struct {
	id   string
	role tunnel.Role
	conn net.Conn
	wake chan struct{}
	stop chan struct{}
	done chan struct{}
	once sync.Once
}

func newEndpoint(id string, role tunnel.Role, conn net.Conn) *endpoint {
	return &endpoint{
		id:   id,
		role: role,
		conn: conn,
		wake: make(chan struct{}, 1),
		stop: make(chan struct{}),
		done: make(chan struct{}),
	}
}

func (ep *endpoint) shutdown() {
	ep.once.Do(func() {
		close(ep.stop)
		_ = ep.conn.Close()
	})
}

func (ep *endpoint) nudge() {
	select {
	case ep.wake <- struct{}{}:
	default:
	}
}

func (ep *endpoint) writeLoop(r *Relay) {
	defer close(ep.done)
	for {
		payload, session, ok := r.takeOutbound(ep)
		if !ok {
			select {
			case <-ep.stop:
				return
			case <-ep.wake:
			}
			continue
		}
		frame, err := tunnel.Encode(tunnel.Data{Session: session, Payload: payload})
		if err != nil {
			continue
		}
		if err := writeFull(ep.conn, frame); err != nil {
			return
		}
	}
}

func writeFull(c net.Conn, b []byte) error {
	for len(b) > 0 {
		n, err := c.Write(b)
		if err != nil {
			return err
		}
		b = b[n:]
	}
	return nil
}
