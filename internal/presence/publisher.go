package presence

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/IBM/sarama"
)

const (
	queueSize      = 1024
	publishBackoff = 200 * time.Millisecond
	maxPublishTry  = 8
)

// Publisher enqueues presence events for asynchronous Kafka delivery.
type Publisher interface {
	Enqueue(Event) bool
	Flush(ctx context.Context) error
	Close() error
	Published() []Event
}

// KafkaPublisher drains a queue onto a SyncProducer.
type KafkaPublisher struct {
	topic string
	prod  sarama.SyncProducer
	log   io.Writer

	ch     chan Event
	stop   chan struct{}
	done   chan struct{}
	mu     sync.Mutex
	closed bool
}

// NewKafkaPublisher starts a background worker. prod must have Return.Successes enabled.
func NewKafkaPublisher(topic string, prod sarama.SyncProducer, log io.Writer) *KafkaPublisher {
	p := &KafkaPublisher{
		topic: topic,
		prod:  prod,
		log:   log,
		ch:    make(chan Event, queueSize),
		stop:  make(chan struct{}),
		done:  make(chan struct{}),
	}
	go p.loop()
	return p
}

func (p *KafkaPublisher) Enqueue(ev Event) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		p.logf("presence enqueue dropped after close event_type=%s session_id=%s\n", ev.EventType, ev.SessionID)
		return false
	}
	select {
	case p.ch <- ev:
		return true
	default:
		p.logf("presence enqueue full event_type=%s session_id=%s endpoint_type=%s endpoint_id=%s reason=%s\n",
			ev.EventType, ev.SessionID, ev.EndpointType, ev.EndpointID, ev.Reason)
		return false
	}
}

func (p *KafkaPublisher) loop() {
	defer close(p.done)
	for {
		select {
		case <-p.stop:
			for {
				select {
				case ev := <-p.ch:
					p.publishWithRetry(context.Background(), ev)
				default:
					return
				}
			}
		case ev := <-p.ch:
			p.publishWithRetry(context.Background(), ev)
		}
	}
}

func (p *KafkaPublisher) publishWithRetry(ctx context.Context, ev Event) {
	var last error
	for i := 0; i < maxPublishTry; i++ {
		if err := ctx.Err(); err != nil {
			p.logf("presence publish canceled event_type=%s session_id=%s err=%v\n", ev.EventType, ev.SessionID, err)
			return
		}
		if err := p.publishOnce(ev); err != nil {
			last = err
			p.logf("presence publish retry=%d event_type=%s session_id=%s endpoint_type=%s endpoint_id=%s err=%v\n",
				i+1, ev.EventType, ev.SessionID, ev.EndpointType, ev.EndpointID, err)
			time.Sleep(publishBackoff * time.Duration(i+1))
			continue
		}
		return
	}
	p.logf("presence publish failed event_type=%s session_id=%s endpoint_type=%s endpoint_id=%s reason=%s err=%v\n",
		ev.EventType, ev.SessionID, ev.EndpointType, ev.EndpointID, ev.Reason, last)
}

func (p *KafkaPublisher) publishOnce(ev Event) error {
	raw, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	_, _, err = p.prod.SendMessage(&sarama.ProducerMessage{
		Topic: p.topic,
		Key:   sarama.StringEncoder(KafkaKey(ev.EndpointType, ev.EndpointID)),
		Value: sarama.ByteEncoder(raw),
	})
	return err
}

// Flush waits until the queue is empty or ctx ends. Best-effort during shutdown.
func (p *KafkaPublisher) Flush(ctx context.Context) error {
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	for {
		if len(p.ch) == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			return fmt.Errorf("presence: flush timeout remaining=%d", len(p.ch))
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func (p *KafkaPublisher) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	close(p.stop)
	p.mu.Unlock()
	<-p.done
	if p.prod != nil {
		return p.prod.Close()
	}
	return nil
}

func (p *KafkaPublisher) Published() []Event { return nil }

func (p *KafkaPublisher) logf(format string, args ...any) {
	if p.log == nil {
		return
	}
	fmt.Fprintf(p.log, format, args...)
}

// MemoryPublisher records events for tests. PublishFunc simulates Kafka failures.
type MemoryPublisher struct {
	mu          sync.Mutex
	events      []Event
	PublishFunc func(Event) error
	FailTimes   int
	attempts    int
}

func (m *MemoryPublisher) Enqueue(ev Event) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.PublishFunc != nil {
		m.attempts++
		if err := m.PublishFunc(ev); err != nil {
			if m.FailTimes > 0 && m.attempts <= m.FailTimes {
				return true
			}
		}
	}
	m.events = append(m.events, ev)
	return true
}

func (m *MemoryPublisher) Flush(context.Context) error { return nil }
func (m *MemoryPublisher) Close() error                { return nil }

func (m *MemoryPublisher) Published() []Event {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]Event, len(m.events))
	copy(out, m.events)
	return out
}
