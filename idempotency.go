package ember

import "context"

// EventClaimStatus reports the outcome of Claim on an EventIdempotencyStore.
type EventClaimStatus int

const (
	// EventClaimed means this caller acquired the short in-flight lease and
	// should process the event, then call Complete on success or Release on failure.
	EventClaimed EventClaimStatus = iota
	// EventInFlight means another worker currently holds an active in-flight lease.
	// Callers should return a retryable error (nack) rather than acking.
	EventInFlight
	// EventCompleted means the event was already processed and can be skipped (acked).
	EventCompleted
)

// EventClaim represents an owned in-flight lease on an event idempotency key.
type EventClaim interface {
	Complete(ctx context.Context) error
	Release(ctx context.Context) error
}

// EventIdempotencyStore separates short in-flight leases from completed dedup
// markers so an ungraceful worker crash never causes redeliveries to be skipped
// for the full dedup window.
type EventIdempotencyStore interface {
	Claim(ctx context.Context, key string) (EventClaim, EventClaimStatus, error)
}
