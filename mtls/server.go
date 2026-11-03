// Package mtls proves connection identity with mTLS before accepting HELLO.
package mtls

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"sync"

	"mavlink-device-router-service/tunnel"
)

var (
	// ErrNotLoopback is a listen address that is not 127.0.0.1, localhost, or ::1.
	ErrNotLoopback = errors.New("mtls: listen address must be loopback")
)

// Server accepts mTLS connections and holds them after a matching HELLO.
// It does not forward DATA to any other connection.
type Server struct {
	addr     string
	cfg      *tls.Config
	idents   Table
	ln       net.Listener
	mu       sync.Mutex
	sessions map[string]*session
}

type session struct {
	ident Identity
	conn  net.Conn
}

// NewServer builds a gateway. It does not listen until Start.
func NewServer(addr string, cert tls.Certificate, clientCAs *x509.CertPool, idents Table) (*Server, error) {
	if err := checkLoopback(addr); err != nil {
		return nil, err
	}
	if clientCAs == nil {
		return nil, errors.New("mtls: client CA pool is required")
	}
	return &Server{
		addr: addr,
		cfg: &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{cert},
			ClientAuth:   tls.RequireAndVerifyClientCert,
			ClientCAs:    clientCAs,
		},
		idents:   idents,
		sessions: make(map[string]*session),
	}, nil
}

// Start listens on the configured loopback address.
func (s *Server) Start() error {
	if err := checkLoopback(s.addr); err != nil {
		return err
	}
	ln, err := tls.Listen("tcp", s.addr, s.cfg)
	if err != nil {
		return err
	}
	s.ln = ln
	go s.acceptLoop()
	return nil
}

// Addr is the bound listen address.
func (s *Server) Addr() net.Addr {
	if s.ln == nil {
		return nil
	}
	return s.ln.Addr()
}

// Close stops the listener and every held connection.
func (s *Server) Close() error {
	var err error
	if s.ln != nil {
		err = s.ln.Close()
	}
	s.mu.Lock()
	conns := make([]net.Conn, 0, len(s.sessions))
	for _, sess := range s.sessions {
		conns = append(conns, sess.conn)
	}
	s.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
	return err
}

// Registered returns identities of connections that passed HELLO.
func (s *Server) Registered() []Identity {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Identity, 0, len(s.sessions))
	for _, sess := range s.sessions {
		out = append(out, sess.ident)
	}
	return out
}

func (s *Server) acceptLoop() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		go s.handle(conn)
	}
}

func (s *Server) handle(conn net.Conn) {
	defer conn.Close()

	ident, ok := s.peerIdentity(conn)
	if !ok {
		return
	}

	rd := tunnel.NewReader(conn)
	msg, err := rd.ReadMessage()
	if err != nil {
		return
	}
	hello, ok := msg.(tunnel.Hello)
	if !ok || !helloMatches(hello, ident) {
		return
	}

	sess := &session{ident: ident, conn: conn}
	s.adopt(ident.Fingerprint, sess)
	defer s.drop(ident.Fingerprint, sess)

	for {
		if _, err := rd.ReadMessage(); err != nil {
			return
		}
	}
}

func (s *Server) peerIdentity(conn net.Conn) (Identity, bool) {
	tlsConn, ok := conn.(*tls.Conn)
	if !ok {
		return Identity{}, false
	}
	if err := tlsConn.Handshake(); err != nil {
		return Identity{}, false
	}
	certs := tlsConn.ConnectionState().PeerCertificates
	if len(certs) == 0 {
		return Identity{}, false
	}
	ident, ok := s.idents[Fingerprint(certs[0])]
	return ident, ok
}

func (s *Server) adopt(fp string, sess *session) {
	s.mu.Lock()
	old := s.sessions[fp]
	s.sessions[fp] = sess
	s.mu.Unlock()
	if old != nil {
		_ = old.conn.Close()
	}
}

func (s *Server) drop(fp string, sess *session) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sessions[fp] == sess {
		delete(s.sessions, fp)
	}
}

func helloMatches(h tunnel.Hello, id Identity) bool {
	if h.ID != id.ID {
		return false
	}
	switch id.Role {
	case RoleDMLink:
		return h.Role == tunnel.RoleDMLink
	case RoleGCS:
		return h.Role == tunnel.RoleGCS
	default:
		return false
	}
}

func checkLoopback(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return ErrNotLoopback
	}
	switch host {
	case "127.0.0.1", "localhost", "::1":
		return nil
	default:
		return ErrNotLoopback
	}
}
