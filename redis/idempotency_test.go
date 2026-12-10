package redis_test

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/suite"

	"github.com/klemen-forstneric/ember"
	emberredis "github.com/klemen-forstneric/ember/redis"
)

type IdempotencyStoreSuite struct {
	suite.Suite
	mr     *miniredis.Miniredis
	client *redis.Client
	store  *emberredis.IdempotencyStore
}

func TestIdempotencyStoreSuite(t *testing.T) {
	suite.Run(t, new(IdempotencyStoreSuite))
}

func (s *IdempotencyStoreSuite) SetupTest() {
	s.mr = miniredis.RunT(s.T())
	s.client = redis.NewClient(&redis.Options{Addr: s.mr.Addr()})
	s.T().Cleanup(func() { _ = s.client.Close() })
	s.store = emberredis.NewIdempotencyStore(s.client, 30*time.Second, 24*time.Hour)
}

func (s *IdempotencyStoreSuite) TestClaimInFlightThenComplete() {
	ctx := context.Background()

	c1, status, err := s.store.Claim(ctx, "evt:1")
	s.Require().NoError(err)
	s.Equal(ember.EventClaimed, status)
	s.Require().NotNil(c1)

	// While in flight, a second caller sees EventInFlight (must nack, not skip).
	c2, status, err := s.store.Claim(ctx, "evt:1")
	s.Require().NoError(err)
	s.Equal(ember.EventInFlight, status)
	s.Nil(c2)

	// Completing promotes the key to done with the completed TTL.
	s.Require().NoError(c1.Complete(ctx))
	s.Greater(s.mr.TTL("evt:1"), 23*time.Hour)

	c3, status, err := s.store.Claim(ctx, "evt:1")
	s.Require().NoError(err)
	s.Equal(ember.EventCompleted, status)
	s.Nil(c3)
}

func (s *IdempotencyStoreSuite) TestExpiredInFlightLeaseAllowsRedeliveryAndBlocksStaleRelease() {
	ctx := context.Background()

	stale, status, err := s.store.Claim(ctx, "evt:crash")
	s.Require().NoError(err)
	s.Equal(ember.EventClaimed, status)

	// Simulate pod crash: short inflight lease expires.
	s.mr.FastForward(31 * time.Second)

	fresh, status, err := s.store.Claim(ctx, "evt:crash")
	s.Require().NoError(err)
	s.Equal(ember.EventClaimed, status)
	s.Require().NoError(fresh.Complete(ctx))

	// Stale worker finishing late cannot release or overwrite the completed entry.
	s.Require().NoError(stale.Release(ctx))
	_, status, err = s.store.Claim(ctx, "evt:crash")
	s.Require().NoError(err)
	s.Equal(ember.EventCompleted, status)
}

func (s *IdempotencyStoreSuite) TestReleaseFreesKeyForRetry() {
	ctx := context.Background()

	c1, status, err := s.store.Claim(ctx, "evt:retry")
	s.Require().NoError(err)
	s.Equal(ember.EventClaimed, status)

	s.Require().NoError(c1.Release(ctx))

	c2, status, err := s.store.Claim(ctx, "evt:retry")
	s.Require().NoError(err)
	s.Equal(ember.EventClaimed, status)
	s.Require().NotNil(c2)
}
