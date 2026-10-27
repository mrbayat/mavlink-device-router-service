package kafka

import (
	"errors"
	"testing"
	"time"
)

func TestOpen_EmptyBrokersDoesNotDial(t *testing.T) {
	t.Parallel()
	c, err := Open(nil, time.Second, "", "")
	if !errors.Is(err, errNoBrokers) {
		t.Fatalf("err=%v", err)
	}
	if c != nil {
		t.Fatal("client")
	}
	c, err = Open([]string{}, time.Second, "", "")
	if !errors.Is(err, errNoBrokers) || c != nil {
		t.Fatalf("empty slice: client=%v err=%v", c, err)
	}
}

func TestClose_Nil(t *testing.T) {
	t.Parallel()
	var c *Client
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
}
