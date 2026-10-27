package kafka

import (
	"context"
	"errors"
	"testing"
)

func TestConsume_RequiresFields(t *testing.T) {
	t.Parallel()
	var c *Client
	if _, err := c.Consume("topic", "group", func(context.Context, []byte) error { return nil }, nil); err == nil {
		t.Fatal("nil client accepted")
	}
	c = &Client{}
	if _, err := c.Consume("", "group", func(context.Context, []byte) error { return nil }, nil); err == nil {
		t.Fatal("empty topic accepted")
	}
	if _, err := c.Consume("topic", "", func(context.Context, []byte) error { return nil }, nil); err == nil {
		t.Fatal("empty group accepted")
	}
	if _, err := c.Consume("topic", "group", nil, nil); err == nil {
		t.Fatal("nil handler accepted")
	}
}

func TestClose_NilConsumer(t *testing.T) {
	t.Parallel()
	var c *Consumer
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestMessageHandlerPropagatesErrors(t *testing.T) {
	t.Parallel()
	// Non-nil errors leave the offset unmarked: ConsumeClaim returns before MarkMessage.
	boom := errors.New("db down")
	h := groupHandler{handle: func(context.Context, []byte) error { return boom }}
	if err := h.handle(context.Background(), nil); !errors.Is(err, boom) {
		t.Fatalf("err=%v", err)
	}
}
