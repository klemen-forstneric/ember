package middleware_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/klemen-forstneric/ember"
	"github.com/klemen-forstneric/ember/middleware"
)

type stubClaim struct {
	completed int
	released  int
}

func (c *stubClaim) Complete(context.Context) error { c.completed++; return nil }
func (c *stubClaim) Release(context.Context) error  { c.released++; return nil }

type stubStore struct {
	claim middleware.Claim
	err   error
}

func (s *stubStore) Claim(context.Context, string) (middleware.Claim, error) {
	return s.claim, s.err
}

func TestIdempotent_CompletesOnSuccess(t *testing.T) {
	c := &stubClaim{}
	h := middleware.Idempotent("evt", &stubStore{claim: c}, ember.NopLogger)(
		func(context.Context, *ember.ReceivedEvent) error { return nil },
	)

	require.NoError(t, h(context.Background(), &ember.ReceivedEvent{ID: "e-1"}))
	assert.Equal(t, 1, c.completed)
	assert.Equal(t, 0, c.released)
}

func TestIdempotent_ReleasesOnError(t *testing.T) {
	c := &stubClaim{}
	h := middleware.Idempotent("evt", &stubStore{claim: c}, ember.NopLogger)(
		func(context.Context, *ember.ReceivedEvent) error { return errors.New("boom") },
	)

	require.Error(t, h(context.Background(), &ember.ReceivedEvent{ID: "e-1"}))
	assert.Equal(t, 0, c.completed)
	assert.Equal(t, 1, c.released)
}

// A panic must not leave the claim held until TTL, or redelivery is delayed.
func TestIdempotent_ReleasesOnPanic(t *testing.T) {
	c := &stubClaim{}
	h := middleware.Idempotent("evt", &stubStore{claim: c}, ember.NopLogger)(
		func(context.Context, *ember.ReceivedEvent) error { panic("boom") },
	)

	assert.PanicsWithValue(t, "boom", func() { _ = h(context.Background(), &ember.ReceivedEvent{ID: "e-1"}) })
	assert.Equal(t, 0, c.completed)
	assert.Equal(t, 1, c.released)
}

func TestIdempotent_InFlightReturnsRetryableErrorAndCompletedSkips(t *testing.T) {
	called := false
	next := func(context.Context, *ember.ReceivedEvent) error { called = true; return nil }

	hInFlight := middleware.Idempotent("evt", &stubStore{err: middleware.ErrEventInFlight}, ember.NopLogger)(next)
	assert.ErrorIs(t, hInFlight(context.Background(), &ember.ReceivedEvent{ID: "e-1"}), middleware.ErrEventInFlight)
	assert.False(t, called)

	hCompleted := middleware.Idempotent("evt", &stubStore{}, ember.NopLogger)(next)
	assert.NoError(t, hCompleted(context.Background(), &ember.ReceivedEvent{ID: "e-1"}))
	assert.False(t, called)
}

func TestIdempotent_ReturnsUnavailableOnStoreError(t *testing.T) {
	called := false
	next := func(context.Context, *ember.ReceivedEvent) error { called = true; return nil }

	h := middleware.Idempotent("evt", &stubStore{err: errors.New("redis down")}, ember.NopLogger)(next)
	assert.ErrorIs(t, h(context.Background(), &ember.ReceivedEvent{ID: "e-1"}), middleware.ErrStoreUnavailable)
	assert.False(t, called)
}
