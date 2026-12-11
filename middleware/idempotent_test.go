package middleware_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/klemen-forstneric/ember"
	"github.com/klemen-forstneric/ember/middleware"
)

func lockedIdempotent(t *testing.T, handle ember.HandleFunc) (ember.HandleFunc, *mockLock) {
	t.Helper()
	lock := &mockLock{}
	locker := &mockLocker{}
	locker.On("TryLock", mock.Anything, "evt_e-1").Return(lock, nil)
	return middleware.Idempotent("evt", locker, ember.NopLogger)(handle), lock
}

func TestIdempotent_ReleasesTheLockWhenTheHandlerFails(t *testing.T) {
	h, lock := lockedIdempotent(t, func(context.Context, *ember.ReceivedEvent) error { return errors.New("boom") })
	lock.On("Release", mock.Anything).Return(nil).Once()

	require.Error(t, h(context.Background(), &ember.ReceivedEvent{ID: "e-1"}))
	lock.AssertExpectations(t)
}

func TestIdempotent_KeepsTheLockWhenTheHandlerSucceeds(t *testing.T) {
	h, lock := lockedIdempotent(t, func(context.Context, *ember.ReceivedEvent) error { return nil })

	require.NoError(t, h(context.Background(), &ember.ReceivedEvent{ID: "e-1"}))
	lock.AssertNotCalled(t, "Release", mock.Anything)
}

// A panic must not leave the lock held, or the redelivery is skipped as already
// handled and the event is lost.
func TestIdempotent_ReleasesTheLockWhenTheHandlerPanics(t *testing.T) {
	h, lock := lockedIdempotent(t, func(context.Context, *ember.ReceivedEvent) error { panic("boom") })
	lock.On("Release", mock.Anything).Return(nil).Once()

	assert.PanicsWithValue(t, "boom", func() { _ = h(context.Background(), &ember.ReceivedEvent{ID: "e-1"}) })
	lock.AssertExpectations(t)
}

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

func TestIdempotentStore_CompletesOnSuccess(t *testing.T) {
	c := &stubClaim{}
	h := middleware.IdempotentStore("evt", &stubStore{claim: c}, ember.NopLogger)(
		func(context.Context, *ember.ReceivedEvent) error { return nil },
	)

	require.NoError(t, h(context.Background(), &ember.ReceivedEvent{ID: "e-1"}))
	assert.Equal(t, 1, c.completed)
	assert.Equal(t, 0, c.released)
}

func TestIdempotentStore_ReleasesOnErrorAndPanic(t *testing.T) {
	c1 := &stubClaim{}
	hErr := middleware.IdempotentStore("evt", &stubStore{claim: c1}, ember.NopLogger)(
		func(context.Context, *ember.ReceivedEvent) error { return errors.New("boom") },
	)
	require.Error(t, hErr(context.Background(), &ember.ReceivedEvent{ID: "e-1"}))
	assert.Equal(t, 0, c1.completed)
	assert.Equal(t, 1, c1.released)

	c2 := &stubClaim{}
	hPanic := middleware.IdempotentStore("evt", &stubStore{claim: c2}, ember.NopLogger)(
		func(context.Context, *ember.ReceivedEvent) error { panic("boom") },
	)
	assert.PanicsWithValue(t, "boom", func() { _ = hPanic(context.Background(), &ember.ReceivedEvent{ID: "e-1"}) })
	assert.Equal(t, 0, c2.completed)
	assert.Equal(t, 1, c2.released)
}

func TestIdempotentStore_InFlightReturnsRetryableErrorAndCompletedSkips(t *testing.T) {
	called := false
	next := func(context.Context, *ember.ReceivedEvent) error { called = true; return nil }

	hInFlight := middleware.IdempotentStore("evt", &stubStore{err: middleware.ErrEventInFlight}, ember.NopLogger)(next)
	assert.ErrorIs(t, hInFlight(context.Background(), &ember.ReceivedEvent{ID: "e-1"}), middleware.ErrEventInFlight)
	assert.False(t, called)

	hCompleted := middleware.IdempotentStore("evt", &stubStore{}, ember.NopLogger)(next)
	assert.NoError(t, hCompleted(context.Background(), &ember.ReceivedEvent{ID: "e-1"}))
	assert.False(t, called)
}

func TestIdempotentStore_ReturnsUnavailableOnStoreError(t *testing.T) {
	called := false
	next := func(context.Context, *ember.ReceivedEvent) error { called = true; return nil }

	h := middleware.IdempotentStore("evt", &stubStore{err: errors.New("redis down")}, ember.NopLogger)(next)
	assert.ErrorIs(t, h(context.Background(), &ember.ReceivedEvent{ID: "e-1"}), middleware.ErrLockerUnavailable)
	assert.False(t, called)
}
