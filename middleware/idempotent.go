package middleware

import (
	"context"
	"errors"

	"github.com/klemen-forstneric/ember"
)

var (
	ErrLockerUnavailable = errors.New("ember/middleware: locker unavailable")
	ErrEventInFlight     = errors.New("ember/middleware: event is already in flight")
)

type Lock = ember.Lock

type Locker = ember.Locker

type EventClaim = ember.EventClaim

type EventIdempotencyStore = ember.EventIdempotencyStore

// Idempotent deduplicates events using a single-TTL Locker.
//
// Deprecated: use IdempotentStore with a two-phase EventIdempotencyStore so an
// ungraceful worker crash expires after a short in-flight lease instead of
// skipping redeliveries for the full dedup window.
func Idempotent(keyPrefix string, locker Locker, l ember.LoggerCtx) ember.SubscriptionMiddleware {
	return func(next ember.HandleFunc) ember.HandleFunc {
		return func(ctx context.Context, e *ember.ReceivedEvent) error {
			key := keyPrefix + "_" + e.ID

			lock, err := locker.TryLock(ctx, key)
			if err != nil {
				l.Error(ctx, "Failed to acquire idempotency lock", err, "event_id", e.ID, "key", key)
				return ErrLockerUnavailable
			}

			if lock == nil {
				l.Info(ctx, "Skipping already handled event", "event_id", e.ID, "key", key)
				return nil
			}

			// Released unless the handler succeeds, a panic included, so the
			// redelivery runs instead of being skipped as already handled.
			handled := false
			defer func() {
				if handled {
					return
				}
				ctx := context.WithoutCancel(ctx)
				if relErr := lock.Release(ctx); relErr != nil {
					l.Warn(ctx, "Failed to release idempotency lock", "event_id", e.ID,
						"key", key, "error", relErr)
				}
			}()

			err = next(ctx, e)
			handled = err == nil
			return err
		}
	}
}

// IdempotentStore deduplicates events with a two-phase store: a short in-flight
// lease returns ErrEventInFlight (so duplicate deliveries nack instead of
// acking while work is still running, and a crashed worker's lease expires
// quickly), while completed events are marked done for the full dedup window.
func IdempotentStore(keyPrefix string, store EventIdempotencyStore, l ember.LoggerCtx) ember.SubscriptionMiddleware {
	return func(next ember.HandleFunc) ember.HandleFunc {
		return func(ctx context.Context, e *ember.ReceivedEvent) error {
			key := keyPrefix + "_" + e.ID

			claim, status, err := store.Claim(ctx, key)
			if err != nil {
				l.Error(ctx, "Failed to claim event idempotency key", err, "event_id", e.ID, "key", key)
				return ErrLockerUnavailable
			}

			switch status {
			case ember.EventCompleted:
				l.Info(ctx, "Skipping already handled event", "event_id", e.ID, "key", key)
				return nil
			case ember.EventInFlight:
				return ErrEventInFlight
			}

			handled := false
			defer func() {
				if handled {
					return
				}
				relCtx := context.WithoutCancel(ctx)
				if relErr := claim.Release(relCtx); relErr != nil {
					l.Warn(ctx, "Failed to release event idempotency claim", "event_id", e.ID,
						"key", key, "error", relErr)
				}
			}()

			err = next(ctx, e)
			if err != nil {
				return err
			}

			handled = true
			if compErr := claim.Complete(context.WithoutCancel(ctx)); compErr != nil {
				l.Warn(ctx, "Failed to mark event idempotency key completed", "event_id", e.ID,
					"key", key, "error", compErr)
			}
			return nil
		}
	}
}
