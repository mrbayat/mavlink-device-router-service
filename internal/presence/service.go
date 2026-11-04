package presence

import (
	"context"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/google/uuid"
)

const heartbeatEvery = 5 * time.Second

// Hook is the Router-facing presence API. Tunnel hot path must stay non-blocking.
type Hook interface {
	Connected(role, endpointID string) (presenceSessionID string)
	Disconnected(presenceSessionID, reason string)
	Touch(presenceSessionID string)
	Shutdown(ctx context.Context)
}

type presenceSession struct {
	id             string
	endpointType   string
	endpointID     string
	connectedAt    time.Time
	lastActivityAt time.Time
	closed         bool
}

// Service tracks presence sessions, Redis TTLs, and async Kafka edge events.
type Service struct {
	routerInstanceID string
	store            Store
	pub              Publisher
	log              io.Writer
	now              func() time.Time
	newID            func() string

	mu         sync.Mutex
	bySession  map[string]*presenceSession
	byEndpoint map[string]string

	stopOnce     sync.Once
	shutdownOnce sync.Once
	stop         chan struct{}
	done         chan struct{}
	started      bool
}

// Config wires Redis + Kafka publishers for one process instance.
type Config struct {
	RouterInstanceID string
	Store            Store
	Publisher        Publisher
	Log              io.Writer
}

// New builds a presence service. Call Start before Connected.
func New(cfg Config) *Service {
	if cfg.Store == nil {
		cfg.Store = NopStore{}
	}
	if cfg.Publisher == nil {
		cfg.Publisher = &MemoryPublisher{}
	}
	if cfg.RouterInstanceID == "" {
		cfg.RouterInstanceID = uuid.NewString()
	}
	return &Service{
		routerInstanceID: cfg.RouterInstanceID,
		store:            cfg.Store,
		pub:              cfg.Publisher,
		log:              cfg.Log,
		now:              func() time.Time { return time.Now().UTC() },
		newID:            uuid.NewString,
		bySession:        make(map[string]*presenceSession),
		byEndpoint:       make(map[string]string),
		stop:             make(chan struct{}),
		done:             make(chan struct{}),
	}
}

// Start begins Redis heartbeat refresh for active sessions and the router instance key.
func (s *Service) Start() {
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return
	}
	s.started = true
	s.mu.Unlock()
	go s.heartbeatLoop()
}

func (s *Service) heartbeatLoop() {
	defer close(s.done)
	t := time.NewTicker(heartbeatEvery)
	defer t.Stop()
	s.refreshAll()
	for {
		select {
		case <-s.stop:
			return
		case <-t.C:
			s.refreshAll()
		}
	}
}

func (s *Service) refreshAll() {
	s.mu.Lock()
	sessions := make([]*presenceSession, 0, len(s.bySession))
	for _, sess := range s.bySession {
		if !sess.closed {
			cp := *sess
			sessions = append(sessions, &cp)
		}
	}
	instanceID := s.routerInstanceID
	s.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := s.store.RefreshRouter(ctx, instanceID); err != nil {
		s.logf("presence redis router refresh err=%v\n", err)
	}
	for _, sess := range sessions {
		if err := s.store.Refresh(ctx, sess.endpointType, sess.endpointID, sess.id, instanceID, sess.lastActivityAt); err != nil {
			s.logf("presence redis refresh session_id=%s endpoint_id=%s err=%v\n", sess.id, sess.endpointID, err)
		}
	}
}

// Connected opens a presence session after a policy-validated HELLO. Call it before
// attach closes any prior conn so a previous session can be ended as superseded.
func (s *Service) Connected(role, endpointID string) string {
	epType, ok := EndpointTypeOf(role)
	if !ok || endpointID == "" {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if oldID, ok := s.byEndpoint[endpointID]; ok {
		s.closeLocked(oldID, ReasonSuperseded)
	}
	now := s.now()
	id := s.newID()
	sess := &presenceSession{
		id:             id,
		endpointType:   epType,
		endpointID:     endpointID,
		connectedAt:    now,
		lastActivityAt: now,
	}
	s.bySession[id] = sess
	s.byEndpoint[endpointID] = id
	ev := Event{
		EventID:          s.newID(),
		EventType:        EventConnected,
		SessionID:        id,
		RouterInstanceID: s.routerInstanceID,
		EndpointType:     epType,
		EndpointID:       endpointID,
		At:               now.Format(time.RFC3339),
	}
	s.asyncPut(sess)
	if !s.pub.Enqueue(ev) {
		s.logf("presence connected enqueue failed session_id=%s endpoint_id=%s\n", id, endpointID)
	} else {
		s.logf("presence connected session_id=%s endpoint_type=%s endpoint_id=%s\n", id, epType, endpointID)
	}
	return id
}

// Disconnected ends one presence session once. Duplicate calls are ignored.
func (s *Service) Disconnected(presenceSessionID, reason string) {
	if presenceSessionID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeLocked(presenceSessionID, reason)
}

// Touch updates lastActivityAt in memory only (HEALTH/DATA). No Kafka event.
func (s *Service) Touch(presenceSessionID string) {
	if presenceSessionID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.bySession[presenceSessionID]
	if !ok || sess.closed {
		return
	}
	sess.lastActivityAt = s.now()
}

// Shutdown emits router_shutdown for every open presence session and stops heartbeats.
// It is safe to call more than once.
func (s *Service) Shutdown(ctx context.Context) {
	s.shutdownOnce.Do(func() {
		s.mu.Lock()
		ids := make([]string, 0, len(s.bySession))
		for id, sess := range s.bySession {
			if !sess.closed {
				ids = append(ids, id)
			}
		}
		for _, id := range ids {
			s.closeLocked(id, ReasonRouterShutdown)
		}
		started := s.started
		s.mu.Unlock()

		s.stopOnce.Do(func() { close(s.stop) })
		flushCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		_ = s.pub.Flush(flushCtx)
		if started {
			<-s.done
		}
		_ = s.pub.Close()
	})
}

func (s *Service) closeLocked(presenceSessionID, reason string) {
	sess, ok := s.bySession[presenceSessionID]
	if !ok || sess.closed {
		return
	}
	sess.closed = true
	delete(s.bySession, presenceSessionID)
	if s.byEndpoint[sess.endpointID] == presenceSessionID {
		delete(s.byEndpoint, sess.endpointID)
	}
	now := s.now()
	ev := Event{
		EventID:          s.newID(),
		EventType:        EventDisconnected,
		SessionID:        presenceSessionID,
		RouterInstanceID: s.routerInstanceID,
		EndpointType:     sess.endpointType,
		EndpointID:       sess.endpointID,
		At:               now.Format(time.RFC3339),
		Reason:           reason,
	}
	s.asyncDelete(sess)
	if !s.pub.Enqueue(ev) {
		s.logf("presence disconnected enqueue failed session_id=%s endpoint_id=%s reason=%s\n",
			presenceSessionID, sess.endpointID, reason)
		return
	}
	s.logf("presence disconnected session_id=%s endpoint_type=%s endpoint_id=%s reason=%s\n",
		presenceSessionID, sess.endpointType, sess.endpointID, reason)
}

func (s *Service) asyncPut(sess *presenceSession) {
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := s.store.Put(ctx, sess.endpointType, sess.endpointID, sess.id, s.routerInstanceID, sess.lastActivityAt); err != nil {
			s.logf("presence redis put session_id=%s err=%v\n", sess.id, err)
		}
	}()
}

func (s *Service) asyncDelete(sess *presenceSession) {
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := s.store.Delete(ctx, sess.endpointType, sess.endpointID, sess.id); err != nil {
			s.logf("presence redis delete session_id=%s err=%v\n", sess.id, err)
		}
	}()
}

func (s *Service) logf(format string, args ...any) {
	if s.log == nil {
		return
	}
	fmt.Fprintf(s.log, format, args...)
}

// RouterInstanceID is the process-scoped UUID.
func (s *Service) RouterInstanceID() string { return s.routerInstanceID }

// ActiveCount is the number of open presence sessions (tests).
func (s *Service) ActiveCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, sess := range s.bySession {
		if !sess.closed {
			n++
		}
	}
	return n
}
