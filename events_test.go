package ember

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// fakeEvent
type fakeEvent struct {
	entityID string
	typ      string
}

func (e fakeEvent) EntityID() string { return e.entityID }
func (e fakeEvent) Type() string     { return e.typ }

// orderedEvent
type orderedEvent struct {
	entityID    string
	orderingKey string
}

func (e orderedEvent) EntityID() string    { return e.entityID }
func (e orderedEvent) Type() string        { return "Ordered" }
func (e orderedEvent) OrderingKey() string { return e.orderingKey }

// identifiedEvent
type identifiedEvent struct {
	fakeEvent
	id string
}

func (e identifiedEvent) EventID() string { return e.id }

func TestEventsEmitAndAll(t *testing.T) {
	var buf Events
	a := fakeEvent{entityID: "1", typ: "A"}
	b := fakeEvent{entityID: "1", typ: "B"}

	buf.Emit(a)
	buf.Emit(b)

	require.Equal(t, []Event{a, b}, buf.All())
}

func TestEventsAllClonesBuffer(t *testing.T) {
	var buf Events
	buf.Emit(fakeEvent{entityID: "1", typ: "A"})

	got := buf.All()
	got[0] = fakeEvent{entityID: "x", typ: "X"}

	require.Equal(t, "A", buf.All()[0].Type(), "changing the returned slice changed the buffer")
}

func TestEventsClearThenEmit(t *testing.T) {
	var buf Events
	buf.Emit(fakeEvent{entityID: "1", typ: "A"})
	buf.Clear()
	require.Empty(t, buf.All())

	buf.Emit(fakeEvent{entityID: "1", typ: "B"})
	require.Len(t, buf.All(), 1)
	require.Equal(t, "B", buf.All()[0].Type())
}
