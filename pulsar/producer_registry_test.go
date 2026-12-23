package pulsar

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
)

// ProducerRegistrySuite
type ProducerRegistrySuite struct {
	suite.Suite
	client *mockPulsarClient
}

func TestProducerRegistrySuite(t *testing.T) {
	suite.Run(t, new(ProducerRegistrySuite))
}

func (s *ProducerRegistrySuite) SetupTest() {
	s.client = &mockPulsarClient{}
}

func (s *ProducerRegistrySuite) TestCreatesKeyBasedBatchingProducers() {
	s.client.On("CreateProducer", mock.Anything).Return(nil, nil)

	r := NewProducerRegistry(s.client, map[string]string{"Created": "topic-a"})
	_, err := r.Get(context.Background(), "Created")
	s.Require().NoError(err)

	opts := s.client.createProducerOptions()
	s.Require().Len(opts, 1)
	s.Equal("topic-a", opts[0].Topic)
	s.Equal(pulsar.KeyBasedBatchBuilder, opts[0].BatcherBuilderType)
}

func (s *ProducerRegistrySuite) TestProducersSendAKeyToThePartitionPartitionNames() {
	s.client.On("CreateProducer", mock.Anything).Return(nil, nil)

	r := NewProducerRegistry(s.client, map[string]string{"Created": "topic-a"})
	_, err := r.Get(context.Background(), "Created")
	s.Require().NoError(err)

	route := s.client.createProducerOptions()[0].MessageRouter
	s.Require().NotNil(route)
	for _, key := range []string{"chat-1", "chat-2", "4b3c1f0e-8a5d-4c2b-9e7f-1a2b3c4d5e6f"} {
		p := route(&pulsar.ProducerMessage{Key: key}, partitions(64))
		s.Equal(Partition("topic-a", key, 64), fmt.Sprintf("topic-a-partition-%d", p))
	}
}

func (s *ProducerRegistrySuite) TestCachesOneProducerPerTopic() {
	s.client.On("CreateProducer", mock.Anything).Return(nil, nil)

	r := NewProducerRegistry(s.client, map[string]string{
		"Created": "topic-a",
		"Updated": "topic-a",
		"Removed": "topic-b",
	})

	ctx := context.Background()
	for _, t := range []string{"Created", "Updated", "Created", "Removed"} {
		_, err := r.Get(ctx, t)
		s.Require().NoError(err)
	}

	var topics []string
	for _, o := range s.client.createProducerOptions() {
		topics = append(topics, o.Topic)
	}
	s.Equal([]string{"topic-a", "topic-b"}, topics)
}

func (s *ProducerRegistrySuite) TestUnmappedEventTypeIsAnError() {
	r := NewProducerRegistry(s.client, map[string]string{"Created": "topic-a"})

	_, err := r.Get(context.Background(), "Unknown")
	s.Require().Error(err)
	s.Contains(err.Error(), "Unknown")
	s.client.AssertNotCalled(s.T(), "CreateProducer", mock.Anything)
}

func (s *ProducerRegistrySuite) TestCreateFailureIsNotCached() {
	s.client.On("CreateProducer", mock.Anything).Return(nil, errors.New("broker down")).Once()
	s.client.On("CreateProducer", mock.Anything).Return(nil, nil).Once()

	r := NewProducerRegistry(s.client, map[string]string{"Created": "topic-a"})
	ctx := context.Background()

	_, err := r.Get(ctx, "Created")
	s.Require().Error(err)

	_, err = r.Get(ctx, "Created")
	s.Require().NoError(err)
	s.Len(s.client.createProducerOptions(), 2)
}

func (s *ProducerRegistrySuite) TestSlowCreationDoesNotHoldUpOtherTopics() {
	started, release := make(chan struct{}), make(chan struct{})
	s.client.On("CreateProducer", mock.MatchedBy(func(o pulsar.ProducerOptions) bool { return o.Topic == "ws.slow" })).
		Run(func(mock.Arguments) { close(started); <-release }).Return(nil, nil).Once()
	s.client.On("CreateProducer", mock.MatchedBy(func(o pulsar.ProducerOptions) bool { return o.Topic == "ws.fast" })).Return(nil, nil).Once()
	r := NewProducerRegistry(s.client, map[string]string{
		"Slow": "ws.slow",
		"Fast": "ws.fast",
	})
	ctx := context.Background()

	slowDone := make(chan error, 1)
	go func() {
		_, err := r.Get(ctx, "Slow")
		slowDone <- err
	}()
	<-started

	fastDone := make(chan error, 1)
	go func() {
		_, err := r.Get(ctx, "Fast")
		fastDone <- err
	}()
	select {
	case err := <-fastDone:
		s.NoError(err)
	case <-time.After(time.Second):
		s.FailNow("a slow creation held up another topic")
	}

	close(release)
	s.NoError(<-slowDone)
}

func (s *ProducerRegistrySuite) TestStopsWaitingForASlowCreationWhenTheContextEnds() {
	ctx, cancel := context.WithCancel(context.Background())
	release := make(chan struct{})
	s.client.On("CreateProducer", mock.Anything).Run(func(mock.Arguments) { cancel(); <-release }).Return(nil, nil).Once()
	r := NewProducerRegistry(s.client, map[string]string{"Created": "topic-a"})

	_, err := r.Get(ctx, "Created")
	s.ErrorIs(err, context.Canceled)

	close(release)
	_, err = r.Get(context.Background(), "Created")
	s.NoError(err)
	s.Len(s.client.createProducerOptions(), 1)
}

func (s *ProducerRegistrySuite) TestConcurrentGetsForOneTopicCreateOneProducer() {
	synctest.Test(s.T(), func(t *testing.T) {
		release := make(chan struct{})
		s.client.On("CreateProducer", mock.Anything).Run(func(mock.Arguments) { <-release }).Return(nil, nil)
		r := NewProducerRegistry(s.client, map[string]string{"Delta": "ws"})

		var wg sync.WaitGroup
		for range 5 {
			wg.Go(func() {
				_, err := r.Get(context.Background(), "Delta")
				s.NoError(err)
			})
		}
		synctest.Wait()
		close(release)
		wg.Wait()

		s.client.AssertNumberOfCalls(t, "CreateProducer", 1)
	})
}

// fakePulsarProducer
type fakePulsarProducer struct {
	pulsar.Producer
	sendErr error
	sent    int
	closed  int
}

func (p *fakePulsarProducer) SendAsync(_ context.Context, msg *pulsar.ProducerMessage, cb func(pulsar.MessageID, *pulsar.ProducerMessage, error)) {
	p.sent++
	cb(nil, msg, p.sendErr)
}

func (p *fakePulsarProducer) Close() { p.closed++ }

func (s *ProducerRegistrySuite) TestRecreatesClosedProducerOnNextSend() {
	p1 := &fakePulsarProducer{sendErr: pulsar.ErrProducerClosed}
	p2 := &fakePulsarProducer{}
	s.client.On("CreateProducer", mock.Anything).Return(p1, nil).Once()
	s.client.On("CreateProducer", mock.Anything).Return(p2, nil).Once()

	r := NewProducerRegistry(s.client, map[string]string{"Created": "topic-a"})
	ctx := context.Background()

	prod, err := r.Get(ctx, "Created")
	s.Require().NoError(err)

	var sendErr error
	prod.SendAsync(ctx, &pulsar.ProducerMessage{}, func(_ pulsar.MessageID, _ *pulsar.ProducerMessage, err error) {
		sendErr = err
	})
	s.ErrorIs(sendErr, pulsar.ErrProducerClosed)
	s.Equal(1, p1.closed)

	sendErr = errors.New("not called")
	prod.SendAsync(ctx, &pulsar.ProducerMessage{}, func(_ pulsar.MessageID, _ *pulsar.ProducerMessage, err error) {
		sendErr = err
	})
	s.NoError(sendErr)
	s.Equal(1, p2.sent)
	s.Zero(p2.closed)
	s.client.AssertNumberOfCalls(s.T(), "CreateProducer", 2)

	s.Require().NoError(r.Close())
	s.Equal(1, p1.closed, "old producer not closed twice")
	s.Equal(1, p2.closed, "recreated producer closed on registry Close")
}

func (s *ProducerRegistrySuite) TestDoesNotResetOnTransientSendError() {
	p1 := &fakePulsarProducer{sendErr: errors.New("temporary timeout")}
	s.client.On("CreateProducer", mock.Anything).Return(p1, nil).Once()

	r := NewProducerRegistry(s.client, map[string]string{"Created": "topic-a"})
	ctx := context.Background()

	prod, err := r.Get(ctx, "Created")
	s.Require().NoError(err)

	prod.SendAsync(ctx, &pulsar.ProducerMessage{}, func(pulsar.MessageID, *pulsar.ProducerMessage, error) {})
	s.Zero(p1.closed)

	prod.SendAsync(ctx, &pulsar.ProducerMessage{}, func(pulsar.MessageID, *pulsar.ProducerMessage, error) {})
	s.Equal(2, p1.sent)
	s.client.AssertNumberOfCalls(s.T(), "CreateProducer", 1)
}
