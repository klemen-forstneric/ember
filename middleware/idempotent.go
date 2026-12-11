package middleware

import (
	"context"
	"errors"

	"github.com/klemen-forstneric/ember"
)

var (
	ErrStoreUnavailable = errors.New("ember/middleware: idempotency store unavailable")
	ErrEventInFlight    = errors.New("ember/middleware: event is already in flight")
)

// Lease represents an owned in-flight lease on an event idempotency key.
type Lease interface {
	Complete(ctx context.Context) error
	Release(ctx context.Context) error
}

// IdempotencyStore separates short in-flight leases from completed dedup
// markers so an ungraceful worker crash expires quickly instead of skipping
// redeliveries for the full dedup window.
//
// TryAcquire returns:
//   - (lease, nil) when the caller acquired the lease and must call Complete on
//     success or Release on failure;
//   - (nil, nil) when the event was already completed and should be skipped;
//   - (nil, ErrEventInFlight) when another worker currently holds the lease.
type IdempotencyStore interface {
	TryAcquire(ctx context.Context, key string) (Lease, error)
}

// Idempotent deduplicates events with a two-phase store: a short in-flight
// lease returns ErrEventInFlight (so duplicate deliveries nack instead of
// acking while work is still running, and a crashed worker's lease expires
// quickly), while completed events are marked done for the full dedup window.
func Idempotent(keyPrefix string, store IdempotencyStore, l ember.LoggerCtx) ember.SubscriptionMiddleware {
	return func(next ember.HandleFunc) ember.HandleFunc {
		return func(ctx context.Context, e *ember.ReceivedEvent) error {
			key := keyPrefix + "_" + e.ID

			lease, err := store.TryAcquire(ctx, key)
			if errors.Is(err, ErrEventInFlight) {
				return ErrEventInFlight
			}
			if err != nil {
				l.Error(ctx, "Failed to acquire event idempotency lease", err, "event_id", e.ID, "key", key)
				return ErrStoreUnavailable
			}
			if lease == nil {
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
				relCtx := context.WithoutCancel(ctx)
				if relErr := lease.Release(relCtx); relErr != nil {
					l.Warn(ctx, "Failed to release event idempotency lease", "event_id", e.ID,
						"key", key, "error", relErr)
				}
			}()

			err = next(ctx, e)
			if err != nil {
				return err
			}

			handled = true
			if compErr := lease.Complete(context.WithoutCancel(ctx)); compErr != nil {
				l.Warn(ctx, "Failed to mark event idempotency key completed", "event_id", e.ID,
					"key", key, "error", compErr)
			}
			return nil
		}
	}
}
