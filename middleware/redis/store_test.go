package redis_test

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/suite"

	"github.com/klemen-forstneric/ember/middleware"
	mwredis "github.com/klemen-forstneric/ember/middleware/redis"
)

type StoreSuite struct {
	suite.Suite
	mr     *miniredis.Miniredis
	client *goredis.Client
	store  *mwredis.Store
}

func TestStoreSuite(t *testing.T) {
	suite.Run(t, new(StoreSuite))
}

func (s *StoreSuite) SetupTest() {
	s.mr = miniredis.RunT(s.T())
	s.client = goredis.NewClient(&goredis.Options{Addr: s.mr.Addr()})
	s.T().Cleanup(func() { _ = s.client.Close() })
	s.store = mwredis.NewStore(s.client, mwredis.Config{
		Prefix:       "ember:idem:",
		InflightTTL:  30 * time.Second,
		CompletedTTL: 24 * time.Hour,
	})
}

func (s *StoreSuite) TestTryAcquireInFlightThenComplete() {
	ctx := context.Background()

	c1, err := s.store.TryAcquire(ctx, "evt:1")
	s.Require().NoError(err)
	s.Require().NotNil(c1)

	// While in flight, a second caller sees ErrEventInFlight (must nack, not skip).
	c2, err := s.store.TryAcquire(ctx, "evt:1")
	s.ErrorIs(err, middleware.ErrEventInFlight)
	s.Nil(c2)

	// Completing promotes the key to done with the completed TTL.
	s.Require().NoError(c1.Complete(ctx))
	s.Greater(s.mr.TTL("ember:idem:evt:1"), 23*time.Hour)

	c3, err := s.store.TryAcquire(ctx, "evt:1")
	s.Require().NoError(err)
	s.Nil(c3)
}

func (s *StoreSuite) TestExpiredInFlightLeaseAllowsRedeliveryAndBlocksStaleRelease() {
	ctx := context.Background()

	stale, err := s.store.TryAcquire(ctx, "evt:crash")
	s.Require().NoError(err)
	s.Require().NotNil(stale)

	// Simulate pod crash: short inflight lease expires.
	s.mr.FastForward(31 * time.Second)

	fresh, err := s.store.TryAcquire(ctx, "evt:crash")
	s.Require().NoError(err)
	s.Require().NotNil(fresh)
	s.Require().NoError(fresh.Complete(ctx))

	// Stale worker finishing late cannot release or overwrite the completed entry.
	s.Require().NoError(stale.Release(ctx))
	c, err := s.store.TryAcquire(ctx, "evt:crash")
	s.Require().NoError(err)
	s.Nil(c)
}

func (s *StoreSuite) TestReleaseFreesKeyForRetry() {
	ctx := context.Background()

	c1, err := s.store.TryAcquire(ctx, "evt:retry")
	s.Require().NoError(err)
	s.Require().NotNil(c1)

	s.Require().NoError(c1.Release(ctx))

	c2, err := s.store.TryAcquire(ctx, "evt:retry")
	s.Require().NoError(err)
	s.Require().NotNil(c2)
}

func (s *StoreSuite) TestLegacyLockerHexTokenTreatedAsCompleted() {
	ctx := context.Background()

	// Legacy ember/redis.Locker wrote a 32-char hex token with the dedup TTL.
	s.Require().NoError(s.mr.Set("ember:idem:evt:legacy", "0123456789abcdef0123456789abcdef"))

	c, err := s.store.TryAcquire(ctx, "evt:legacy")
	s.Require().NoError(err)
	s.Nil(c)
}

func (s *StoreSuite) TestCorruptEntryReturnsError() {
	ctx := context.Background()

	s.Require().NoError(s.mr.Set("ember:idem:evt:corrupt", "not-json-or-legacy-token"))

	c, err := s.store.TryAcquire(ctx, "evt:corrupt")
	s.Require().Error(err)
	s.Nil(c)
}
