package ember

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
)

// mockSource is a Source without Unsubscribe.
type mockSource struct{ mock.Mock }

func (m *mockSource) Subscribe(ctx context.Context, name string) (<-chan AckableEventEnvelope, error) {
	args := m.Called(ctx, name)
	ch, _ := args.Get(0).(<-chan AckableEventEnvelope)
	return ch, args.Error(1)
}

func (m *mockSource) Stop() { m.Called() }

// mockUnsubscribingSource is a Source that can end one subscription.
type mockUnsubscribingSource struct{ mockSource }

func (m *mockUnsubscribingSource) Unsubscribe(name string) error { return m.Called(name).Error(0) }

func TestUnsubscribeDelegatesToTheSource(t *testing.T) {
	src := &mockUnsubscribingSource{}
	src.On("Unsubscribe", "ws.c1").Return(errors.New("not subscribed"))
	s := NewSubscriber(nil, src, nil, NopLogger)

	err := s.Unsubscribe("ws.c1")

	assert.EqualError(t, err, "not subscribed")
	src.AssertExpectations(t)
}

func TestUnsubscribeWithoutSourceSupportErrors(t *testing.T) {
	s := NewSubscriber(nil, &mockSource{}, nil, NopLogger)

	assert.ErrorIs(t, s.Unsubscribe("ws.c1"), ErrUnsubscribeUnsupported)
}

// mockConsumer records Stop.
type mockConsumer struct{ mock.Mock }

func (m *mockConsumer) Run(ctx context.Context, name string, ch <-chan AckableEventEnvelope, consume ConsumeFunc) {
	m.Called(ctx, name, ch, consume)
}

func (m *mockConsumer) Stop() { m.Called() }

// Handlers ack through the source's consumers, so the source closes only after they finish.
func TestStopDrainsTheConsumerBeforeStoppingTheSource(t *testing.T) {
	var order []string
	src := &mockSource{}
	src.On("Stop").Run(func(mock.Arguments) { order = append(order, "source") })
	consumer := &mockConsumer{}
	consumer.On("Stop").Run(func(mock.Arguments) { order = append(order, "consumer") })
	s := NewSubscriber(nil, src, consumer, NopLogger)

	s.Stop()

	assert.Equal(t, []string{"consumer", "source"}, order)
}

type stubSubscription struct {
	name string
}

func (s stubSubscription) Name() string { return s.name }
func (s stubSubscription) Handle(ctx context.Context, e *ReceivedEvent) error {
	return nil
}

type stubEventMarshaler struct {
	unmarshalErr error
}

func (m stubEventMarshaler) Marshal(ctx context.Context, e Event) (*MarshaledEvent, error) {
	return nil, nil
}
func (m stubEventMarshaler) Unmarshal(ctx context.Context, e *MarshaledEvent) (Event, error) {
	return nil, m.unmarshalErr
}

type inlineConsumer struct{}

func (inlineConsumer) Run(ctx context.Context, name string, ch <-chan AckableEventEnvelope, consume ConsumeFunc) {
	for env := range ch {
		consume(ctx, env)
	}
}
func (inlineConsumer) Stop() {}

func TestSubscribeNacksUnmarshalErrorAndAcksUnknownEvent(t *testing.T) {
	cases := []struct {
		name     string
		err      error
		wantAck  bool
		wantNack bool
	}{
		{name: "unknown event acks", err: ErrUnknownEvent, wantAck: true},
		{name: "wrapped unknown event acks", err: errors.Join(errors.New("wrap"), ErrUnknownEvent), wantAck: true},
		{name: "unmarshal error nacks", err: errors.New("bad json"), wantNack: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ch := make(chan AckableEventEnvelope, 1)
			var acked, nacked bool
			ch <- AckableEventEnvelope{
				EventEnvelope: EventEnvelope{
					ID:       "evt-1",
					EntityID: "ent-1",
					Event:    &MarshaledEvent{Type: "order.created", Data: []byte(`{}`)},
				},
				Ack:  func() { acked = true },
				Nack: func() { nacked = true },
			}
			close(ch)

			src := &mockSource{}
			src.On("Subscribe", mock.Anything, "sub").Return((<-chan AckableEventEnvelope)(ch), nil)
			s := NewSubscriber(stubEventMarshaler{unmarshalErr: tc.err}, src, inlineConsumer{}, NopLogger)

			err := s.Subscribe(context.Background(), stubSubscription{name: "sub"})
			assert.NoError(t, err)
			assert.Equal(t, tc.wantAck, acked)
			assert.Equal(t, tc.wantNack, nacked)
		})
	}
}
