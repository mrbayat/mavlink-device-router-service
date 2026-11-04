package presence

import (
	"context"
	"encoding/json"
	"fmt"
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

// RedisStore writes presence keys on the shared Redis client.
type RedisStore struct {
	client *goredis.Client
}

// NewRedisStore uses the process Redis client.
func NewRedisStore(c *redis.Client) *RedisStore {
	return &RedisStore{client: c.Underlying()}
}

func sessionKey(endpointType, endpointID, sessionID string) string {
	return fmt.Sprintf("presence:%s:%s:%s", endpointType, endpointID, sessionID)
}

func routerKey(routerInstanceID string) string {
	return "presence:router:" + routerInstanceID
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
	return s.client.Set(ctx, sessionKey(endpointType, endpointID, sessionID), raw, sessionTTL).Err()
}

func (s *RedisStore) Delete(ctx context.Context, endpointType, endpointID, sessionID string) error {
	if s == nil || s.client == nil {
		return nil
	}
	return s.client.Del(ctx, sessionKey(endpointType, endpointID, sessionID)).Err()
}

func (s *RedisStore) RefreshRouter(ctx context.Context, routerInstanceID string) error {
	if s == nil || s.client == nil {
		return nil
	}
	return s.client.Set(ctx, routerKey(routerInstanceID), routerInstanceID, routerTTL).Err()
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
