package presence

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"mavlink-device-router-service/internal/redis"
)

const (
	sessionTTL = 15 * time.Second
	routerTTL  = 15 * time.Second
)

// Store persists live presence keys. Failures must not stop the tunnel.
type Store interface {
	Put(ctx context.Context, endpointType, endpointID, sessionID, routerInstanceID string, lastActivity time.Time) error
	Refresh(ctx context.Context, endpointType, endpointID, sessionID, routerInstanceID string, lastActivity time.Time) error
	Delete(ctx context.Context, endpointType, endpointID, sessionID string) error
	RefreshRouter(ctx context.Context, routerInstanceID string) error
}

type redisValue struct {
	SessionID        string `json:"session_id"`
	RouterInstanceID string `json:"router_instance_id"`
	LastActivityAt   string `json:"last_activity_at"`
}

// KeyPrefixes are Redis key prefixes from router YAML.
type KeyPrefixes struct {
	Session string
	Router  string
}

// RedisStore writes presence keys on the shared Redis client.
type RedisStore struct {
	client         *goredis.Client
	sessionPrefix  string
	routerPrefix   string
}

// NewRedisStore uses the process Redis client and configured key prefixes.
func NewRedisStore(c *redis.Client, keys KeyPrefixes) *RedisStore {
	return &RedisStore{
		client:        c.Underlying(),
		sessionPrefix: strings.TrimSpace(keys.Session),
		routerPrefix:  strings.TrimSpace(keys.Router),
	}
}

func (s *RedisStore) sessionKey(endpointType, endpointID, sessionID string) string {
	return fmt.Sprintf("%s%s:%s:%s", s.sessionPrefix, endpointType, endpointID, sessionID)
}

func (s *RedisStore) routerKey(routerInstanceID string) string {
	return s.routerPrefix + routerInstanceID
}

func (s *RedisStore) Put(ctx context.Context, endpointType, endpointID, sessionID, routerInstanceID string, lastActivity time.Time) error {
	return s.setSession(ctx, endpointType, endpointID, sessionID, routerInstanceID, lastActivity)
}

func (s *RedisStore) Refresh(ctx context.Context, endpointType, endpointID, sessionID, routerInstanceID string, lastActivity time.Time) error {
	return s.setSession(ctx, endpointType, endpointID, sessionID, routerInstanceID, lastActivity)
}

func (s *RedisStore) setSession(ctx context.Context, endpointType, endpointID, sessionID, routerInstanceID string, lastActivity time.Time) error {
	if s == nil || s.client == nil {
		return nil
	}
	raw, err := json.Marshal(redisValue{
		SessionID:        sessionID,
		RouterInstanceID: routerInstanceID,
		LastActivityAt:   lastActivity.UTC().Format(time.RFC3339),
	})
	if err != nil {
		return err
	}
	return s.client.Set(ctx, s.sessionKey(endpointType, endpointID, sessionID), raw, sessionTTL).Err()
}

func (s *RedisStore) Delete(ctx context.Context, endpointType, endpointID, sessionID string) error {
	if s == nil || s.client == nil {
		return nil
	}
	return s.client.Del(ctx, s.sessionKey(endpointType, endpointID, sessionID)).Err()
}

func (s *RedisStore) RefreshRouter(ctx context.Context, routerInstanceID string) error {
	if s == nil || s.client == nil {
		return nil
	}
	return s.client.Set(ctx, s.routerKey(routerInstanceID), routerInstanceID, routerTTL).Err()
}

// NopStore ignores all Redis operations.
type NopStore struct{}

func (NopStore) Put(context.Context, string, string, string, string, time.Time) error {
	return nil
}
func (NopStore) Refresh(context.Context, string, string, string, string, time.Time) error {
	return nil
}
func (NopStore) Delete(context.Context, string, string, string) error { return nil }
func (NopStore) RefreshRouter(context.Context, string) error          { return nil }
