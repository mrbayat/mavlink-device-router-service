package kafka

import (
	"errors"
	"strings"
	"time"

	"github.com/IBM/sarama"
)

var errNoBrokers = errors.New("kafka: no brokers")

// Client is a broker connection shared by reachability checks and the policy consumer.
type Client struct {
	inner sarama.Client
}

// Open dials the brokers and reads metadata. An empty broker list does not touch the network.
func Open(brokers []string, timeout time.Duration, username, password string) (*Client, error) {
	if len(brokers) == 0 {
		return nil, errNoBrokers
	}
	for _, b := range brokers {
		if strings.TrimSpace(b) == "" {
			return nil, errNoBrokers
		}
	}
	sc := sarama.NewConfig()
	sc.Net.DialTimeout = timeout
	sc.Net.ReadTimeout = timeout
	sc.Net.WriteTimeout = timeout
	sc.Version = sarama.V2_8_0_0
	sc.Metadata.AllowAutoTopicCreation = false
	sc.Producer.Return.Successes = true
	sc.Producer.RequiredAcks = sarama.WaitForAll
	sc.Producer.Retry.Max = 5
	sc.Consumer.Return.Errors = true
	sc.Consumer.Offsets.Initial = sarama.OffsetOldest
	sc.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{sarama.NewBalanceStrategyRange()}
	if username != "" && password != "" {
		sc.Net.SASL.Enable = true
		sc.Net.SASL.Handshake = true
		sc.Net.SASL.Mechanism = sarama.SASLTypePlaintext
		sc.Net.SASL.User = username
		sc.Net.SASL.Password = password
	}
	c, err := sarama.NewClient(brokers, sc)
	if err != nil {
		return nil, err
	}
	if len(c.Brokers()) == 0 {
		_ = c.Close()
		return nil, errors.New("kafka: no reachable brokers")
	}
	return &Client{inner: c}, nil
}

// NewSyncProducer builds a SyncProducer on the shared client for presence events.
func (c *Client) NewSyncProducer() (sarama.SyncProducer, error) {
	if c == nil || c.inner == nil {
		return nil, errors.New("kafka: closed client")
	}
	return sarama.NewSyncProducerFromClient(c.inner)
}

// BrokerCount is the number of brokers in the current metadata.
func (c *Client) BrokerCount() int {
	if c == nil || c.inner == nil {
		return 0
	}
	return len(c.inner.Brokers())
}

// Close drops the broker client. A nil client is not an error.
func (c *Client) Close() error {
	if c == nil || c.inner == nil {
		return nil
	}
	return c.inner.Close()
}
