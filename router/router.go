// Package router combines mTLS identity, connection grants, and bidirectional DATA.
package router

import (
	"crypto/tls"
	"crypto/x509"
	"net"
	"sync"
	"time"

	"mavlink-device-router-service/internal/presence"
	"mavlink-device-router-service/mtls"
	"mavlink-device-router-service/tunnel"
)

// Router accepts Tunnel clients over mTLS and forwards DATA for granted pairs.
type Router struct {
	tls *tls.Config

	mu        sync.Mutex
	policy    *File
	ln        net.Listener
	conns     map[string]*endpoint
	byFP      map[string]*endpoint
	sessions  map[uint32]*session
	byDMLink  map[string]uint32
	byGCS     map[string]uint32
	takeovers map[string]*takeovers
	nextSess  uint32
	drops     uint64
	log       logger
	presence  presence.Hook

	writeTimeout time.Duration
}

type session struct {
	id       uint32
	dmLinkID string
	gcsID    string
}

// Option configures a Router.
type Option func(*Router)

// New builds a router that has TLS materials but no policy until Apply.
func New(cert tls.Certificate, clientCAs *x509.CertPool, opts ...Option) *Router {
	r := &Router{
		tls: &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{cert},
			ClientAuth:   tls.RequireAndVerifyClientCert,
			ClientCAs:    clientCAs,
		},
		conns:     make(map[string]*endpoint),
		byFP:      make(map[string]*endpoint),
		sessions:  make(map[uint32]*session),
		byDMLink:  make(map[string]uint32),
		byGCS:     make(map[string]uint32),
		takeovers: make(map[string]*takeovers),

		writeTimeout: defaultWriteTimeout,
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// Listen starts accepting connections on addr. A valid policy may be applied later.
func (r *Router) Listen(addr string) error {
	ln, err := tls.Listen("tcp", addr, r.tls)
	if err != nil {
		return err
	}
	r.ln = ln
	go r.acceptLoop()
	return nil
}

// Addr is the bound listen address.
func (r *Router) Addr() net.Addr {
	if r.ln == nil {
		return nil
	}
	return r.ln.Addr()
}

// Close stops the listener and every connection.
func (r *Router) Close() error {
	var err error
	if r.ln != nil {
		err = r.ln.Close()
	}
	r.mu.Lock()
	conns := make([]net.Conn, 0, len(r.conns))
	for _, ep := range r.conns {
		conns = append(conns, ep.conn)
	}
	r.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
	return err
}

// Connected reports whether id has a live accepted connection.
func (r *Router) Connected(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.conns[id]
	return ok
}

// Apply replaces the current policy and revokes sessions whose grant is gone.
func (r *Router) Apply(f *File) {
	var revoked []*session
	r.mu.Lock()
	r.policy = f
	for _, s := range r.sessions {
		if !f.hasGrant(s.dmLinkID, s.gcsID) {
			revoked = append(revoked, s)
		}
	}
	for _, s := range revoked {
		r.freeSessionLocked(s.id, "revoked")
	}
	r.mu.Unlock()
	for _, s := range revoked {
		r.sendRevoked(s.gcsID)
	}
}

// Reload reads identities and grants together and Apply once.
// Listen, server_name, and certs stay as started. Either invalid file keeps the last policy.
func (r *Router) Reload(identitiesPath, grantsPath string) error {
	f, err := LoadFiles(identitiesPath, grantsPath)
	if err != nil {
		return err
	}
	r.Apply(f)
	return nil
}

func (r *Router) sendRevoked(gcsID string) {
	r.sendClose(gcsID, tunnel.CloseRevoked)
}

func (r *Router) sendClose(peerID string, reason tunnel.CloseReason) {
	r.mu.Lock()
	peer := r.conns[peerID]
	r.mu.Unlock()
	if peer != nil {
		_ = peer.write(tunnel.Close{Reason: reason})
	}
}

type closeNotice struct {
	peerID string
	reason tunnel.CloseReason
}

func (r *Router) flushCloses(notices []closeNotice) {
	for _, n := range notices {
		r.sendClose(n.peerID, n.reason)
	}
}

func (r *Router) acceptLoop() {
	for {
		conn, err := r.ln.Accept()
		if err != nil {
			return
		}
		go r.handle(conn)
	}
}

func (r *Router) handle(conn net.Conn) {
	defer conn.Close()

	fp, ok := r.lookupPeer(conn)
	if !ok {
		return
	}
	rd := tunnel.NewReader(conn)
	ident, ok, knownInPolicy := r.readHello(rd, fp)
	if !ok {
		return
	}

	ep := newEndpoint(ident, conn, r.writeTimeout)
	// Presence supersede must run before attach closes the prior conn; otherwise the
	// old handle defer emits detach and Connected never sees the previous session.
	if knownInPolicy && r.presence != nil {
		ep.presenceSessionID = r.presence.Connected(ident.Role, ident.ID)
	}
	r.attach(ep)
	defer func() {
		r.detach(ep)
		if ep.presenceSessionID != "" && r.presence != nil {
			r.presence.Disconnected(ep.presenceSessionID, presence.ReasonDetach)
		}
	}()

	for {
		msg, err := rd.ReadMessage()
		if err != nil {
			return
		}
		ep.lastSeen.Store(time.Now().UnixNano())
		r.dispatch(ep, msg)
	}
}

func (r *Router) currentPolicy() *File {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.policy
}

func (r *Router) lookupPeer(conn net.Conn) (string, bool) {
	tlsConn, ok := conn.(*tls.Conn)
	if !ok {
		return "", false
	}
	if err := tlsConn.Handshake(); err != nil {
		return "", false
	}
	certs := tlsConn.ConnectionState().PeerCertificates
	if len(certs) == 0 {
		return "", false
	}
	fp := mtls.Fingerprint(certs[0])
	policy := r.currentPolicy()
	if policy == nil {
		return fp, true
	}
	_, ok = policy.Idents[fp]
	return fp, ok
}

func (r *Router) readHello(rd *tunnel.Reader, fp string) (mtls.Identity, bool, bool) {
	msg, err := rd.ReadMessage()
	if err != nil {
		return mtls.Identity{}, false, false
	}
	hello, ok := msg.(tunnel.Hello)
	if !ok || hello.ID == "" {
		return mtls.Identity{}, false, false
	}
	role := roleOf(hello.Role)
	if role == "" {
		return mtls.Identity{}, false, false
	}

	policy := r.currentPolicy()
	if policy == nil {
		return mtls.Identity{ID: hello.ID, Role: role, Fingerprint: fp}, true, false
	}
	got, ok := policy.Idents[fp]
	if !ok || !helloMatches(hello, got) {
		return mtls.Identity{}, false, false
	}
	return got, true, true
}

func (r *Router) dispatch(ep *endpoint, msg tunnel.Message) {
	switch m := msg.(type) {
	case tunnel.OpenSession:
		r.openSession(ep, m.DMLinkID)
	case tunnel.Data:
		r.touchPresence(ep)
		r.forward(ep, m)
	case tunnel.Health:
		r.touchPresence(ep)
		// Echo so agents can keep the dead-peer timer alive without a GCS session.
		_ = ep.write(tunnel.Health{})
	}
}

func (r *Router) touchPresence(ep *endpoint) {
	if r.presence == nil || ep.presenceSessionID == "" {
		return
	}
	r.presence.Touch(ep.presenceSessionID)
}

func (r *Router) openSession(ep *endpoint, dmLinkID string) {
	if ep.ident.Role != mtls.RoleGCS {
		ep.deny(tunnel.DenyBadRequest)
		return
	}
	sid, reason := r.tryOpen(ep.ident.ID, dmLinkID)
	if reason != 0 {
		ep.deny(reason)
		return
	}
	_ = ep.write(tunnel.SessionOK{Session: sid, DMLinkID: dmLinkID})
	r.log.event("event", "session_open", "dm_link", dmLinkID, "gcs", ep.ident.ID, "session", formatUint(sid))
}

func (r *Router) tryOpen(gcsID, dmLinkID string) (uint32, tunnel.DenyReason) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.policy == nil {
		return 0, tunnel.DenyPolicyUnavailable
	}
	devIdent, known := r.policy.ByID[dmLinkID]
	if !known || devIdent.Role != mtls.RoleDMLink || !r.policy.hasGrant(dmLinkID, gcsID) {
		return 0, tunnel.DenyUnauthorized
	}
	dev, online := r.conns[dmLinkID]
	if !online || dev.ident.Role != mtls.RoleDMLink {
		return 0, tunnel.DenyDMLinkOffline
	}
	_, dmLinkTaken := r.byDMLink[dmLinkID]
	_, gcsTaken := r.byGCS[gcsID]
	if dmLinkTaken || gcsTaken {
		return 0, tunnel.DenyBadRequest
	}
	sid := r.allocSessionLocked()
	r.sessions[sid] = &session{id: sid, dmLinkID: dmLinkID, gcsID: gcsID}
	r.byDMLink[dmLinkID] = sid
	r.byGCS[gcsID] = sid
	return sid, 0
}

func (r *Router) forward(ep *endpoint, d tunnel.Data) {
	r.mu.Lock()
	peer, outSess := r.forwardPeerLocked(ep, d.Session)
	r.mu.Unlock()
	if peer == nil {
		r.addDrop()
		return
	}
	if err := peer.write(tunnel.Data{Session: outSess, Payload: append([]byte(nil), d.Payload...)}); err != nil {
		r.addDrop()
	}
}

func (r *Router) forwardPeerLocked(ep *endpoint, inSess uint32) (*endpoint, uint32) {
	switch ep.ident.Role {
	case mtls.RoleDMLink:
		sid, ok := r.byDMLink[ep.ident.ID]
		if !ok || inSess != 0 {
			return nil, 0
		}
		s := r.sessions[sid]
		return r.conns[s.gcsID], s.id
	case mtls.RoleGCS:
		sid, ok := r.byGCS[ep.ident.ID]
		if !ok {
			return nil, 0
		}
		s := r.sessions[sid]
		if inSess != s.id {
			return nil, 0
		}
		return r.conns[s.dmLinkID], 0
	default:
		return nil, 0
	}
}

func (r *Router) attach(ep *endpoint) {
	var olds []*endpoint
	var notices []closeNotice
	r.mu.Lock()
	if old := r.byFP[ep.ident.Fingerprint]; old != nil && old != ep {
		r.noteTakeoverLocked(old, time.Now())
		notices = append(notices, r.dropConnLocked(old)...)
		olds = append(olds, old)
	}
	if old := r.conns[ep.ident.ID]; old != nil && old != ep {
		r.noteTakeoverLocked(old, time.Now())
		notices = append(notices, r.dropConnLocked(old)...)
		olds = append(olds, old)
	}
	r.byFP[ep.ident.Fingerprint] = ep
	r.conns[ep.ident.ID] = ep
	r.mu.Unlock()
	for _, old := range olds {
		_ = old.conn.Close()
	}
	r.flushCloses(notices)
}

func (r *Router) detach(ep *endpoint) {
	r.mu.Lock()
	var notices []closeNotice
	if r.conns[ep.ident.ID] == ep {
		notices = r.dropConnLocked(ep)
	}
	r.mu.Unlock()
	r.flushCloses(notices)
}

func (r *Router) dropConnLocked(ep *endpoint) []closeNotice {
	var notices []closeNotice
	if r.conns[ep.ident.ID] == ep {
		delete(r.conns, ep.ident.ID)
	}
	if r.byFP[ep.ident.Fingerprint] == ep {
		delete(r.byFP, ep.ident.Fingerprint)
	}
	if sid, ok := r.byDMLink[ep.ident.ID]; ok {
		if s := r.sessions[sid]; s != nil {
			notices = append(notices, closeNotice{peerID: s.gcsID, reason: tunnel.CloseNormal})
		}
		r.freeSessionLocked(sid, "disconnect")
	}
	if sid, ok := r.byGCS[ep.ident.ID]; ok {
		if s := r.sessions[sid]; s != nil {
			notices = append(notices, closeNotice{peerID: s.dmLinkID, reason: tunnel.CloseNormal})
		}
		r.freeSessionLocked(sid, "disconnect")
	}
	return notices
}

func (r *Router) freeSessionLocked(sid uint32, reason string) {
	s, ok := r.sessions[sid]
	if !ok {
		return
	}
	delete(r.sessions, sid)
	delete(r.byDMLink, s.dmLinkID)
	delete(r.byGCS, s.gcsID)
	r.log.event("event", "session_close", "dm_link", s.dmLinkID, "gcs", s.gcsID, "reason", reason)
}

func (r *Router) allocSessionLocked() uint32 {
	for {
		r.nextSess++
		if r.nextSess == 0 {
			r.nextSess = 1
		}
		if _, taken := r.sessions[r.nextSess]; !taken {
			return r.nextSess
		}
	}
}

func helloMatches(h tunnel.Hello, id mtls.Identity) bool {
	return h.ID == id.ID && roleOf(h.Role) == id.Role
}

func roleOf(role tunnel.Role) string {
	switch role {
	case tunnel.RoleDMLink:
		return mtls.RoleDMLink
	case tunnel.RoleGCS:
		return mtls.RoleGCS
	default:
		return ""
	}
}
