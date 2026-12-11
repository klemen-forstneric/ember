// Package redis provides a Redis/Valkey-backed implementation of
// middleware.IdempotencyStore for use with middleware.Idempotent.
package redis

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/klemen-forstneric/ember/middleware"
)

type entryStatus string

const (
	statusInflight entryStatus = "inflight"
	statusDone     entryStatus = "done"
)

// completeScript promotes an in-flight lease to done with the completed TTL
// only if the key still holds our exact inflight entry, so a slow worker whose
// lease expired cannot clobber a newer worker's state.
var completeScript = goredis.NewScript(`
if redis.call("get", KEYS[1]) == ARGV[1] then
	redis.call("set", KEYS[1], ARGV[2], "PX", ARGV[3])
	return 1
end
return 0
`)

// releaseScript deletes the key only if it still holds our exact inflight
// entry, so a holder whose lease already expired cannot delete another
// worker's lease or completed marker.
var releaseScript = goredis.NewScript(`
if redis.call("get", KEYS[1]) == ARGV[1] then
	return redis.call("del", KEYS[1])
end
return 0
`)

type entry struct {
	Status entryStatus `json:"s"`
	Nonce  string      `json:"n,omitempty"`
}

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
		s.inflightTTL = 30 * time.Second
	}
	if s.completedTTL <= 0 {
		s.completedTTL = 24 * time.Hour
	}
	return s
}

func (s *Store) TryAcquire(ctx context.Context, key string) (middleware.Lease, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return nil, err
	}
	nonce := hex.EncodeToString(raw[:])

	inflight, err := json.Marshal(entry{Status: statusInflight, Nonce: nonce})
	if err != nil {
		return nil, fmt.Errorf("ember/middleware/redis: encode inflight entry: %w", err)
	}

	fullKey := s.prefix + key
	args := goredis.SetArgs{
		Mode: "NX",
		Get:  true,
		TTL:  s.inflightTTL,
	}

	previous, err := s.client.SetArgs(ctx, fullKey, inflight, args).Result()
	if errors.Is(err, goredis.Nil) {
		return &lease{
			client:       s.client,
			key:          fullKey,
			inflight:     string(inflight),
			completedTTL: s.completedTTL,
		}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("ember/middleware/redis: acquire: %w", err)
	}

	var e entry
	if err := json.Unmarshal([]byte(previous), &e); err != nil {
		// Rolling-deploy compatibility: the legacy ember/redis.Locker stored a
		// 16-byte random token as a 32-char hex string for the full dedup TTL.
		if len(previous) == 32 {
			if _, hexErr := hex.DecodeString(previous); hexErr == nil {
				return nil, nil
			}
		}
		return nil, fmt.Errorf("ember/middleware/redis: decode entry: %w", err)
	}

	switch {
	case e.Status == statusInflight && e.Nonce == nonce:
		return &lease{
			client:       s.client,
			key:          fullKey,
			inflight:     string(inflight),
			completedTTL: s.completedTTL,
		}, nil
	case e.Status == statusInflight:
		return nil, middleware.ErrEventInFlight
	case e.Status == statusDone:
		return nil, nil
	default:
		return nil, fmt.Errorf("ember/middleware/redis: unknown entry status %q", e.Status)
	}
}

type lease struct {
	client       goredis.Cmdable
	key          string
	inflight     string
	completedTTL time.Duration
}

func (l *lease) Complete(ctx context.Context) error {
	done, err := json.Marshal(entry{Status: statusDone})
	if err != nil {
		return fmt.Errorf("ember/middleware/redis: encode completed entry: %w", err)
	}
	return completeScript.Run(ctx, l.client, []string{l.key},
		l.inflight, done, strconv.FormatInt(l.completedTTL.Milliseconds(), 10)).Err()
}

func (l *lease) Release(ctx context.Context) error {
	return releaseScript.Run(ctx, l.client, []string{l.key}, l.inflight).Err()
}

var _ middleware.IdempotencyStore = (*Store)(nil)
