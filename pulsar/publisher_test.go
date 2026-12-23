package pulsar

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/klemen-forstneric/ember"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
)

func envelope(eventType, entityID string) []ember.EventEnvelope {
	return []ember.EventEnvelope{{
		ID:          "evt-1",
		EntityID:    entityID,
		OrderingKey: entityID,
		Event:       &ember.MarshaledEvent{Type: eventType, Data: []byte(`{"k":"v"}`)},
		Metadata:    ember.Metadata{MetadataKeyCorrelationID: "corr-1"},
		Timestamp:   time.Unix(0, 0).UTC(),
	}}
}

func twoEnvelopes(eventType string) []ember.EventEnvelope {
	e := envelope(eventType, "e1")
	e = append(e, ember.EventEnvelope{
		ID:          "evt-2",
		EntityID:    "e2",
		OrderingKey: "e2",
		Event:       &ember.MarshaledEvent{Type: eventType, Data: []byte(`{"k":"v"}`)},
		Metadata:    ember.Metadata{MetadataKeyCorrelationID: "corr-2"},
		Timestamp:   time.Unix(0, 0).UTC(),
	})
	return e
}

// PublisherSuite
type PublisherSuite struct {
	suite.Suite
	reg *mockProducerRegistry
}

func TestPublisherSuite(t *testing.T) {
	suite.Run(t, new(PublisherSuite))
}

func (s *PublisherSuite) SetupTest() {
	s.reg = &mockProducerRegistry{}
}

func (s *PublisherSuite) TestRoutesByEventType() {
	prod := &mockProducer{}
	prod.On("SendAsync", mock.Anything, mock.Anything, mock.Anything).Return(nil)
	s.reg.On("Get", mock.Anything, "order.created").Return(prod, nil)
	p := NewPublisher(s.reg, 0)

	err := p.Publish(context.Background(), envelope("order.created", "e1"))
	s.Require().NoError(err)

	sent := prod.sent()
	s.Require().Len(sent, 1)
	s.Equal("e1", sent[0].Key)
}

func (s *PublisherSuite) TestKeysTheMessageByTheOrderingKey() {
	prod := &mockProducer{}
	prod.On("SendAsync", mock.Anything, mock.Anything, mock.Anything).Return(nil)
	s.reg.On("Get", mock.Anything, "message.started").Return(prod, nil)
	e := envelope("message.started", "message-1")
	e[0].OrderingKey = "chat-1"

	err := NewPublisher(s.reg, 0).Publish(context.Background(), e)
	s.Require().NoError(err)

	sent := prod.sent()
	s.Require().Len(sent, 1)
	s.Equal("chat-1", sent[0].Key)
}

func (s *PublisherSuite) TestUnmappedTypeErrors() {
	s.reg.On("Get", mock.Anything, "payment.refunded").Return(nil, errors.New("unmapped event type"))
	p := NewPublisher(s.reg, 0)

	err := p.Publish(context.Background(), envelope("payment.refunded", "e1"))
	s.Error(err)
}

func (s *PublisherSuite) TestMissingCorrelationIDErrorsBeforeResolvingAProducer() {
	p := NewPublisher(s.reg, 0)

	e := envelope("order.created", "e1")
	e[0].Metadata = ember.Metadata{}

	err := p.Publish(context.Background(), e)
	s.Error(err)
	s.reg.AssertNotCalled(s.T(), "Get")
}

func (s *PublisherSuite) TestAggregatesSendErrors() {
	prod := &mockProducer{}
	prod.On("SendAsync", mock.Anything, mock.Anything, mock.Anything).Return(errors.New("boom"))
	s.reg.On("Get", mock.Anything, "order.created").Return(prod, nil)
	p := NewPublisher(s.reg, 0)

	err := p.Publish(context.Background(), envelope("order.created", "e1"))
	s.Error(err)
}

func (s *PublisherSuite) TestFailingSendReturnsError() {
	prod := &mockProducer{}
	prod.On("SendAsync", mock.Anything, mock.MatchedBy(func(m *pulsar.ProducerMessage) bool {
		return m.Key == "e1"
	}), mock.Anything).Return(errors.New("boom"))
	prod.On("SendAsync", mock.Anything, mock.MatchedBy(func(m *pulsar.ProducerMessage) bool {
		return m.Key == "e2"
	}), mock.Anything).Return(nil)
	s.reg.On("Get", mock.Anything, "order.created").Return(prod, nil)
	p := NewPublisher(s.reg, 0)

	err := p.Publish(context.Background(), twoEnvelopes("order.created"))
	s.Error(err)
}

func (s *PublisherSuite) TestFullySuccessfulBatchReturnsNil() {
	prod := &mockProducer{}
	prod.On("SendAsync", mock.Anything, mock.Anything, mock.Anything).Return(nil)
	s.reg.On("Get", mock.Anything, "order.created").Return(prod, nil)
	p := NewPublisher(s.reg, 0)

	err := p.Publish(context.Background(), twoEnvelopes("order.created"))
	s.Require().NoError(err)
}

func (s *PublisherSuite) TestOversizedEnvelopeRejectedBeforeAnySend() {
	prod := &mockProducer{}
	s.reg.On("Get", mock.Anything, "order.created").Return(prod, nil)
	belowEnvelopeSize := 10
	p := NewPublisher(s.reg, belowEnvelopeSize)

	err := p.Publish(context.Background(), envelope("order.created", "e1"))

	s.Error(err)
	prod.AssertNotCalled(s.T(), "SendAsync")
}

func (s *PublisherSuite) TestStopsWaitingForTheBrokerWhenTheContextEnds() {
	ctx, cancel := context.WithCancel(context.Background())
	s.reg.On("Get", mock.Anything, "order.created").Return(unackedProducer{onSend: cancel}, nil)

	err := NewPublisher(s.reg, 0).Publish(ctx, envelope("order.created", "e1"))

	s.ErrorIs(err, context.Canceled)
}

func (s *PublisherSuite) TestEmptyIsNoop() {
	p := NewPublisher(s.reg, 0)

	err := p.Publish(context.Background(), []ember.EventEnvelope{})
	s.Require().NoError(err)
	s.reg.AssertNotCalled(s.T(), "Get")
}

func (s *PublisherSuite) TestCloseClosesRegistry() {
	s.reg.On("Close").Return(nil)
	p := NewPublisher(s.reg, 0)

	s.Require().NoError(p.Close())
	s.reg.AssertNumberOfCalls(s.T(), "Close", 1)
}
