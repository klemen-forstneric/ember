package redis

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/klemen-forstneric/ember"
)

const (
	defaultInflightTTL  = time.Minute
	defaultCompletedTTL = 24 * time.Hour

	inflightPrefix = "inflight:"
	completedValue = "done"
)

// completeScript promotes an in-flight lease to "done" with the completed TTL
// only if the key still holds our token, so a slow worker whose lease expired
// cannot clobber a newer worker's state.
var completeScript = redis.NewScript(`
if redis.call("get", KEYS[1]) == ARGV[1] then
	redis.call("set", KEYS[1], ARGV[2], "PX", ARGV[3])
	return 1
end
return 0
`)

// IdempotencyStore implements ember.EventIdempotencyStore on Redis/Valkey using
// single-key atomic SET NX GET and Lua CAS scripts (Cluster-mode compatible).
type IdempotencyStore struct {
	client       redis.Cmdable
	inflightTTL  time.Duration
	completedTTL time.Duration
}

// NewIdempotencyStore creates a two-phase event idempotency store. Non-positive
// TTLs fall back to 1m (in-flight) and 24h (completed).
func NewIdempotencyStore(client redis.Cmdable, inflightTTL, completedTTL time.Duration) *IdempotencyStore {
	if inflightTTL <= 0 {
		inflightTTL = defaultInflightTTL
	}
	if completedTTL <= 0 {
		completedTTL = defaultCompletedTTL
	}
	return &IdempotencyStore{
		client:       client,
		inflightTTL:  inflightTTL,
		completedTTL: completedTTL,
	}
}

func (s *IdempotencyStore) Claim(ctx context.Context, key string) (ember.EventClaim, ember.EventClaimStatus, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return nil, 0, err
	}
	val := inflightPrefix + hex.EncodeToString(raw[:])

	previous, err := s.client.SetArgs(ctx, key, val, redis.SetArgs{
		Mode: "NX",
		Get:  true,
		TTL:  s.inflightTTL,
	}).Result()
	if errors.Is(err, redis.Nil) {
		return &eventClaim{client: s.client, key: key, token: val, completedTTL: s.completedTTL}, ember.EventClaimed, nil
	}
	if err != nil {
		return nil, 0, err
	}
	if previous == val {
		return &eventClaim{client: s.client, key: key, token: val, completedTTL: s.completedTTL}, ember.EventClaimed, nil
	}
	if previous == completedValue {
		return nil, ember.EventCompleted, nil
	}
	return nil, ember.EventInFlight, nil
}

type eventClaim struct {
	client       redis.Cmdable
	key          string
	token        string
	completedTTL time.Duration
}

func (c *eventClaim) Complete(ctx context.Context) error {
	return completeScript.Run(ctx, c.client, []string{c.key},
		c.token, completedValue, strconv.FormatInt(c.completedTTL.Milliseconds(), 10)).Err()
}

func (c *eventClaim) Release(ctx context.Context) error {
	return releaseScript.Run(ctx, c.client, []string{c.key}, c.token).Err()
}

var _ ember.EventIdempotencyStore = (*IdempotencyStore)(nil)
