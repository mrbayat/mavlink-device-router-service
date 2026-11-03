package redis

import (
	"context"
	"fmt"
	"strconv"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// Config is one Redis client. Host, port, DB, and password come from the environment.
type Config struct {
	Host         string
	Port         string
	Password     string
	DB           int
	DialTimeout  time.Duration
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
	PoolSize     int
	MaxRetries   int
}

// Client is the Redis connection used by the process.
type Client struct {
	inner *goredis.Client
}

// Open builds a client and pings it. It does not write business keys.
func Open(cfg Config) (*Client, error) {
	if _, err := strconv.Atoi(cfg.Port); err != nil {
		return nil, fmt.Errorf("REDIS_PORT: %w", err)
	}
	opts := &goredis.Options{
		Addr:         cfg.Host + ":" + cfg.Port,
		Password:     cfg.Password,
		DB:           cfg.DB,
		DialTimeout:  cfg.DialTimeout,
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
		PoolSize:     cfg.PoolSize,
		MaxRetries:   cfg.MaxRetries,
	}
	c := goredis.NewClient(opts)
	ctx, cancel := context.WithTimeout(context.Background(), cfg.DialTimeout)
	defer cancel()
	if err := c.Ping(ctx).Err(); err != nil {
		_ = c.Close()
		return nil, err
	}
	return &Client{inner: c}, nil
}

// Close drops the client.
func (c *Client) Close() error {
	if c == nil || c.inner == nil {
		return nil
	}
	return c.inner.Close()
}

// Underlying exposes the go-redis client for adapters in this package.
func (c *Client) Underlying() *goredis.Client {
	if c == nil {
		return nil
	}
	return c.inner
}
