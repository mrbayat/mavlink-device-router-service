package kafka

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/IBM/sarama"
)

// MessageHandler processes one policy Kafka value. A nil return marks the offset.
// A non-nil return leaves the offset unmarked so the message is retried.
type MessageHandler func(ctx context.Context, value []byte) error

// Consumer reads mavlink.router.policy.events until Close.
type Consumer struct {
	group  sarama.ConsumerGroup
	topic  string
	handle MessageHandler
	cancel context.CancelFunc
	done   chan struct{}
	log    io.Writer
}

// Consume starts a consumer group on the shared client. topic and groupID must be non-empty.
// Each Router process needs its own groupID so every instance receives every revision.
func (c *Client) Consume(topic, groupID string, handle MessageHandler, log io.Writer) (*Consumer, error) {
	if c == nil || c.inner == nil {
		return nil, errors.New("kafka: closed client")
	}
	topic = strings.TrimSpace(topic)
	groupID = strings.TrimSpace(groupID)
	if topic == "" || groupID == "" {
		return nil, errors.New("kafka: topic and group id required")
	}
	if handle == nil {
		return nil, errors.New("kafka: handler required")
	}
	group, err := sarama.NewConsumerGroupFromClient(groupID, c.inner)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	cons := &Consumer{
		group:  group,
		topic:  topic,
		handle: handle,
		cancel: cancel,
		done:   make(chan struct{}),
		log:    log,
	}
	go cons.loop(ctx)
	return cons, nil
}

func (c *Consumer) loop(ctx context.Context) {
	defer close(c.done)
	handler := &groupHandler{handle: c.handle}
	for {
		err := c.group.Consume(ctx, []string{c.topic}, handler)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			c.logf("kafka consumer: %v\n", err)
		}
	}
}

// Close stops the consume loop and drops the group. The shared Client stays open.
func (c *Consumer) Close() error {
	if c == nil {
		return nil
	}
	if c.cancel != nil {
		c.cancel()
	}
	if c.done != nil {
		<-c.done
	}
	if c.group != nil {
		return c.group.Close()
	}
	return nil
}

func (c *Consumer) logf(format string, args ...any) {
	if c == nil || c.log == nil {
		return
	}
	_, _ = fmt.Fprintf(c.log, format, args...)
}

type groupHandler struct {
	handle MessageHandler
}

func (groupHandler) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (groupHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }

func (h groupHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case <-sess.Context().Done():
			return nil
		case msg, ok := <-claim.Messages():
			if !ok {
				return nil
			}
			if err := h.handle(sess.Context(), msg.Value); err != nil {
				return err
			}
			sess.MarkMessage(msg, "")
		}
	}
}
