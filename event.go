package ember

import (
	"cmp"
	"context"
	"time"
)

// MarshaledEvent
type MarshaledEvent struct {
	Type string
	Data []byte
}

// EventMarshaler
type EventMarshaler interface {
	Marshal(ctx context.Context, e Event) (*MarshaledEvent, error)
	Unmarshal(ctx context.Context, e *MarshaledEvent) (Event, error)
}

// EventRepository
type EventRepository interface {
	Save(ctx context.Context, envelopes []EventEnvelope) error
}

// EventEnvelope
type EventEnvelope struct {
	ID          string
	EntityID    string
	OrderingKey string
	Version     uint64
	Index       int
	Event       *MarshaledEvent
	Metadata    Metadata
	Timestamp   time.Time
}

// AckableEventEnvelope
type AckableEventEnvelope struct {
	EventEnvelope

	Ack  func()
	Nack func()
}

// Event
type Event interface {
	EntityID() string
	Type() string
}

// OrderingKeyer
type OrderingKeyer interface {
	OrderingKey() string
}

// EventIDer
type EventIDer interface {
	EventID() string
}

// ReceivedEvent
type ReceivedEvent struct {
	Event

	ID        string
	Metadata  Metadata
	Timestamp time.Time
}

// envelopeBuilder
type envelopeBuilder struct {
	ider      IDer
	metadata  MetadataGetter
	marshaler EventMarshaler
}

// staged
type staged struct {
	event   Event
	version uint64
	index   int
}

func (s staged) OrderingKey() string {
	if e, ok := s.event.(OrderingKeyer); ok {
		return e.OrderingKey()
	}
	return s.event.EntityID()
}

func (b envelopeBuilder) Build(ctx context.Context, events []staged) ([]EventEnvelope, error) {
	metadata, err := b.metadata.Get(ctx)
	if err != nil {
		return nil, err
	}

	envelopes := make([]EventEnvelope, 0, len(events))
	for _, e := range events {
		marshaled, err := b.marshaler.Marshal(ctx, e.event)
		if err != nil {
			return nil, err
		}
		id := b.ider.ID()
		if e, ok := e.event.(EventIDer); ok {
			id = cmp.Or(e.EventID(), id)
		}
		envelopes = append(envelopes, EventEnvelope{
			ID:          id,
			EntityID:    e.event.EntityID(),
			OrderingKey: e.OrderingKey(),
			Version:     e.version,
			Index:       e.index,
			Event:       marshaled,
			Metadata:    metadata,
			Timestamp:   time.Now().UTC(),
		})
	}
	return envelopes, nil
}
