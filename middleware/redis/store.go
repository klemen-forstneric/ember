// Package redis provides a Redis/Valkey-backed implementation of
// middleware.IdempotencyStore for use with middleware.IdempotentStore.
package redis

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"strconv"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/klemen-forstneric/ember/middleware"
)

const (
	defaultInflightTTL  = 30 * time.Second
	defaultCompletedTTL = 24 * time.Hour

	inflightPrefix = "inflight:"
	completedValue = "done"
)

// completeScript promotes an in-flight lease to "done" with the completed TTL
// only if the key still holds our token, so a slow worker whose lease expired
// cannot clobber a newer worker's state.
var completeScript = goredis.NewScript(`
if redis.call("get", KEYS[1]) == ARGV[1] then
	redis.call("set", KEYS[1], ARGV[2], "PX", ARGV[3])
	return 1
end
return 0
`)

// releaseScript deletes the key only if it still holds our token, so a holder
// whose lease already expired cannot delete another worker's claim or marker.
var releaseScript = goredis.NewScript(`
if redis.call("get", KEYS[1]) == ARGV[1] then
	return redis.call("del", KEYS[1])
end
return 0
`)

// Config tunes a Store's behavior. All fields are optional; the zero value
// uses 30s InflightTTL, 24h CompletedTTL, and no extra key prefix.
type Config struct {
	Prefix       string
	InflightTTL  time.Duration
	CompletedTTL time.Duration
}

// Store implements middleware.IdempotencyStore on Redis/Valkey using
// single-key atomic SET NX GET and Lua CAS scripts (Cluster-mode compatible).
type Store struct {
	client       goredis.Cmdable
	prefix       string
	inflightTTL  time.Duration
	completedTTL time.Duration
}

// NewStore creates a two-phase event idempotency store. Panics if client is nil.
func NewStore(client goredis.Cmdable, cfg Config) *Store {
	if client == nil {
		panic("ember/middleware/redis: client is required")
	}
	s := &Store{
		client:       client,
		prefix:       cfg.Prefix,
		inflightTTL:  cfg.InflightTTL,
		completedTTL: cfg.CompletedTTL,
	}
	if s.inflightTTL <= 0 {
		s.inflightTTL = defaultInflightTTL
	}
	if s.completedTTL <= 0 {
		s.completedTTL = defaultCompletedTTL
	}
	return s
}

func (s *Store) Claim(ctx context.Context, key string) (middleware.Claim, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return nil, err
	}
	val := inflightPrefix + hex.EncodeToString(raw[:])
	fullKey := s.prefix + key

	args := goredis.SetArgs{
		Mode: "NX",
		Get:  true,
		TTL:  s.inflightTTL,
	}

	previous, err := s.client.SetArgs(ctx, fullKey, val, args).Result()
	if errors.Is(err, goredis.Nil) {
		return &claim{client: s.client, key: fullKey, token: val, completedTTL: s.completedTTL}, nil
	}
	if err != nil {
		return nil, err
	}
	if previous == val {
		return &claim{client: s.client, key: fullKey, token: val, completedTTL: s.completedTTL}, nil
	}
	if previous == completedValue {
		return nil, nil
	}
	return nil, middleware.ErrEventInFlight
}

type claim struct {
	client       goredis.Cmdable
	key          string
	token        string
	completedTTL time.Duration
}

func (c *claim) Complete(ctx context.Context) error {
	return completeScript.Run(ctx, c.client, []string{c.key},
		c.token, completedValue, strconv.FormatInt(c.completedTTL.Milliseconds(), 10)).Err()
}

func (c *claim) Release(ctx context.Context) error {
	return releaseScript.Run(ctx, c.client, []string{c.key}, c.token).Err()
}

var _ middleware.IdempotencyStore = (*Store)(nil)
