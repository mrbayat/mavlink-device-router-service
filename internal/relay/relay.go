// Package relay forwards Tunnel DATA payloads between a bound device and GCS pair.
package relay

import (
	"errors"
	"net"
	"sync"

	"mavlink-device-router-service/tunnel"
)

const (
	maxDeviceToGCS = 256
	maxGCSToDevice = 32
)

// Stats counts dropped DATA frames per direction.
type Stats struct {
	DeviceToGCSDrops uint64
	GCSToDeviceDrops uint64
}

// Relay connects two Tunnel connections and forwards DATA between a bound pair.
type Relay struct {
	mu sync.Mutex

	conns    map[string]*endpoint
	bindings map[uint32]*binding
	byDevice map[string]uint32
	byGCS    map[string]uint32
	nextSess uint32
	stats    Stats
}

type direction int

const (
	deviceToGCS direction = iota
	gcsToDevice
)

var (
	// ErrInvalidBind is an empty id or a device and GCS with the same id.
	ErrInvalidBind = errors.New("relay: invalid bind")
	// ErrBadHello means the first message was not a valid HELLO.
	ErrBadHello = errors.New("relay: first message must be a valid HELLO")
)

type binding struct {
	session  uint32
	deviceID string
	gcsID    string
	d2g      *frameQueue
	g2d      *frameQueue
}

func (b *binding) queue(dir direction) *frameQueue {
	if dir == deviceToGCS {
		return b.d2g
	}
	return b.g2d
}

// New returns an empty relay.
func New() *Relay {
	return &Relay{
		conns:    make(map[string]*endpoint),
		bindings: make(map[uint32]*binding),
		byDevice: make(map[string]uint32),
		byGCS:    make(map[string]uint32),
	}
}

// Bind records that deviceID may exchange DATA with gcsID.
// Bind is safe to call while Serve is running and before either HELLO arrives.
func (r *Relay) Bind(deviceID, gcsID string) (uint32, error) {
	if deviceID == "" || gcsID == "" || deviceID == gcsID {
		return 0, ErrInvalidBind
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if sid, ok := r.byDevice[deviceID]; ok {
		r.freeBindingLocked(sid)
	}
	if sid, ok := r.byGCS[gcsID]; ok {
		r.freeBindingLocked(sid)
	}
	sid := r.allocSessionLocked()
	r.bindings[sid] = &binding{
		session:  sid,
		deviceID: deviceID,
		gcsID:    gcsID,
		d2g:      newQueue(maxDeviceToGCS, true),
		g2d:      newQueue(maxGCSToDevice, false),
	}
	r.byDevice[deviceID] = sid
	r.byGCS[gcsID] = sid
	return sid, nil
}

// Stats returns a snapshot of drop counters.
func (r *Relay) Stats() Stats {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stats
}

// Serve reads one Tunnel connection until it closes, then returns.
// Several Serve calls may run at once. Bind and Stats remain safe.
func (r *Relay) Serve(conn net.Conn) error {
	defer conn.Close()

	rd := tunnel.NewReader(conn)
	hello, err := acceptHello(rd)
	if err != nil {
		return err
	}

	ep := r.attach(hello, conn)
	go ep.writeLoop(r)
	defer func() {
		r.detach(ep)
		ep.shutdown()
		<-ep.done
	}()

	for {
		msg, err := rd.ReadMessage()
		if err != nil {
			return err
		}
		// HELLO is only accepted as the first message.
		// HEALTH and session control messages are not forwarded.
		if data, ok := msg.(tunnel.Data); ok {
			r.forward(ep, data)
		}
	}
}

func acceptHello(rd *tunnel.Reader) (tunnel.Hello, error) {
	msg, err := rd.ReadMessage()
	if err != nil {
		return tunnel.Hello{}, err
	}
	hello, ok := msg.(tunnel.Hello)
	if !ok || hello.ID == "" || !validRole(hello.Role) {
		return tunnel.Hello{}, ErrBadHello
	}
	return hello, nil
}

func validRole(role tunnel.Role) bool {
	return role == tunnel.RoleDevice || role == tunnel.RoleGCS
}

func (r *Relay) attach(hello tunnel.Hello, conn net.Conn) *endpoint {
	ep := newEndpoint(hello.ID, hello.Role, conn)
	r.mu.Lock()
	defer r.mu.Unlock()
	if old := r.conns[hello.ID]; old != nil {
		r.dropBindingsForIDLocked(hello.ID)
		old.shutdown()
	}
	r.conns[hello.ID] = ep
	return ep
}

func (r *Relay) detach(ep *endpoint) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.conns[ep.id] != ep {
		return
	}
	delete(r.conns, ep.id)
	r.dropBindingsForIDLocked(ep.id)
}

func (r *Relay) forward(ep *endpoint, m tunnel.Data) {
	r.mu.Lock()
	defer r.mu.Unlock()

	b, ok := r.livePairLocked(ep)
	if !ok {
		r.addDropsLocked(dirForRole(ep.role), 1)
		return
	}

	want, peerID, dir := uint32(0), b.gcsID, deviceToGCS
	if ep.role == tunnel.RoleGCS {
		want, peerID, dir = b.session, b.deviceID, gcsToDevice
	}
	if m.Session != want {
		r.addDropsLocked(dir, 1)
		return
	}
	r.enqueueLocked(b, dir, m.Payload)
	if peer := r.conns[peerID]; peer != nil {
		peer.nudge()
	}
}

func (r *Relay) livePairLocked(ep *endpoint) (*binding, bool) {
	var sid uint32
	var ok bool
	switch ep.role {
	case tunnel.RoleDevice:
		sid, ok = r.byDevice[ep.id]
	case tunnel.RoleGCS:
		sid, ok = r.byGCS[ep.id]
	}
	if !ok {
		return nil, false
	}
	b := r.bindings[sid]
	if b == nil {
		return nil, false
	}
	dev, gcs := r.conns[b.deviceID], r.conns[b.gcsID]
	if dev == nil || gcs == nil || dev.role != tunnel.RoleDevice || gcs.role != tunnel.RoleGCS {
		return nil, false
	}
	if ep != dev && ep != gcs {
		return nil, false
	}
	return b, true
}

func (r *Relay) enqueueLocked(b *binding, dir direction, payload []byte) {
	if b.queue(dir).push(append([]byte(nil), payload...)) {
		r.addDropsLocked(dir, 1)
	}
}

func (r *Relay) takeOutbound(ep *endpoint) ([]byte, uint32, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	b, ok := r.livePairLocked(ep)
	if !ok {
		return nil, 0, false
	}
	if ep.role == tunnel.RoleDevice {
		p, ok := b.g2d.pop()
		return p, 0, ok
	}
	p, ok := b.d2g.pop()
	return p, b.session, ok
}

func (r *Relay) allocSessionLocked() uint32 {
	for {
		r.nextSess++
		if r.nextSess == 0 {
			r.nextSess = 1
		}
		if _, taken := r.bindings[r.nextSess]; !taken {
			return r.nextSess
		}
	}
}

func (r *Relay) dropBindingsForIDLocked(id string) {
	if sid, ok := r.byDevice[id]; ok {
		r.freeBindingLocked(sid)
	}
	if sid, ok := r.byGCS[id]; ok {
		r.freeBindingLocked(sid)
	}
}

func (r *Relay) freeBindingLocked(sid uint32) {
	b, ok := r.bindings[sid]
	if !ok {
		return
	}
	r.addDropsLocked(deviceToGCS, b.d2g.clear())
	r.addDropsLocked(gcsToDevice, b.g2d.clear())
	delete(r.bindings, sid)
	delete(r.byDevice, b.deviceID)
	delete(r.byGCS, b.gcsID)
}

func (r *Relay) addDropsLocked(dir direction, n int) {
	if n <= 0 {
		return
	}
	switch dir {
	case deviceToGCS:
		r.stats.DeviceToGCSDrops += uint64(n)
	case gcsToDevice:
		r.stats.GCSToDeviceDrops += uint64(n)
	}
}

func dirForRole(role tunnel.Role) direction {
	if role == tunnel.RoleGCS {
		return gcsToDevice
	}
	return deviceToGCS
}
