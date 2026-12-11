package pulsar

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/klemen-forstneric/ember"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
)

// fakePulsarConsumer stands in for a *pulsar.Consumer created by the SDK.
type fakePulsarConsumer struct {
	pulsar.Consumer
	in chan pulsar.Message

	mu     sync.Mutex
	closed int
	acked  int
}

func newFakePulsarConsumer() *fakePulsarConsumer {
	return &fakePulsarConsumer{in: make(chan pulsar.Message, 8)}
}

func (c *fakePulsarConsumer) Receive(ctx context.Context) (pulsar.Message, error) {
	select {
	case msg, ok := <-c.in:
		if !ok {
			return nil, errors.New("consumer closed")
		}
		return msg, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *fakePulsarConsumer) Ack(pulsar.Message) error {
	c.mu.Lock()
	c.acked++
	c.mu.Unlock()
	return nil
}

func (c *fakePulsarConsumer) Close() {
	c.mu.Lock()
	c.closed++
	c.mu.Unlock()
}

func (c *fakePulsarConsumer) closeCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *fakePulsarConsumer) ackCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.acked
}

// recordingLogger captures Error calls for asserting close-interceptor logging.
type recordingLogger struct {
	mu     sync.Mutex
	errors []error
}

func (l *recordingLogger) Debug(context.Context, string, ...any) {}
func (l *recordingLogger) Info(context.Context, string, ...any)  {}
func (l *recordingLogger) Warn(context.Context, string, ...any)  {}
func (l *recordingLogger) Error(_ context.Context, _ string, err error, _ ...any) {
	l.mu.Lock()
	l.errors = append(l.errors, err)
	l.mu.Unlock()
}

func (l *recordingLogger) loggedErrors() []error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]error(nil), l.errors...)
}

type ConsumerRegistrySuite struct {
	suite.Suite
	client *mockPulsarClient
}

func TestConsumerRegistrySuite(t *testing.T) { suite.Run(t, new(ConsumerRegistrySuite)) }

func (s *ConsumerRegistrySuite) SetupTest() {
	s.client = &mockPulsarClient{}
}

func (s *ConsumerRegistrySuite) newRegistry(config map[string][]pulsar.ConsumerOptions, logger ember.LoggerCtx) *ConsumerRegistry {
	r := NewConsumerRegistry(s.client, config, logger)
	r.reconnectInitialDelay = 5 * time.Millisecond
	r.reconnectMaxDelay = 20 * time.Millisecond
	return r
}

func (s *ConsumerRegistrySuite) TestRegisteredSubscriptionSubscribesWithItsOptions() {
	c := newFakePulsarConsumer()
	var gotOpts pulsar.ConsumerOptions
	s.client.On("Subscribe", mock.Anything).Run(func(args mock.Arguments) {
		gotOpts = args.Get(0).(pulsar.ConsumerOptions)
	}).Return(c, nil)
	r := s.newRegistry(nil, nil)

	opts := pulsar.ConsumerOptions{Topic: "ws.c1", SubscriptionName: "pod-1", Type: pulsar.Exclusive}
	r.Register("ws.c1", opts)
	consumers, err := r.Get(context.Background(), "ws.c1")

	s.Require().NoError(err)
	s.Len(consumers, 1)
	s.Equal("ws.c1", gotOpts.Topic)
	s.Equal("pod-1", gotOpts.SubscriptionName)
	s.Equal(pulsar.Exclusive, gotOpts.Type)
	s.Len(gotOpts.Interceptors, 1)
	_, ok := gotOpts.Interceptors[0].(pulsar.ConsumerCloseInterceptor)
	s.True(ok, "registry installs a ConsumerCloseInterceptor")
	s.Empty(opts.Interceptors, "caller options slice is not mutated")
}

func (s *ConsumerRegistrySuite) TestCloseInterceptorLogsUnexpectedCauseOnly() {
	c := newFakePulsarConsumer()
	var gotOpts pulsar.ConsumerOptions
	s.client.On("Subscribe", mock.Anything).Run(func(args mock.Arguments) {
		gotOpts = args.Get(0).(pulsar.ConsumerOptions)
	}).Return(c, nil)
	log := &recordingLogger{}
	r := s.newRegistry(map[string][]pulsar.ConsumerOptions{
		"orders": {{Topic: "orders", SubscriptionName: "sub"}},
	}, log)

	_, err := r.Get(context.Background(), "orders")
	s.Require().NoError(err)

	// User-initiated Close passes nil — should not log an error.
	gotOpts.Interceptors.OnConsumerClose(c, nil)
	s.Empty(log.loggedErrors())

	// Unexpected broker close passes the underlying error — logged.
	cause := errors.New("AuthorizationError: Exception occurred while trying to authorize lookup")
	gotOpts.Interceptors.OnConsumerClose(c, cause)
	errs := log.loggedErrors()
	s.Require().Len(errs, 1)
	s.ErrorIs(errs[0], cause)
}

func (s *ConsumerRegistrySuite) TestReleaseClosesTheConsumersAndForgetsTheSubscription() {
	released, kept := newFakePulsarConsumer(), newFakePulsarConsumer()
	s.client.On("Subscribe", mock.MatchedBy(func(o pulsar.ConsumerOptions) bool { return o.Topic == "ws.c1" })).Return(released, nil)
	s.client.On("Subscribe", mock.MatchedBy(func(o pulsar.ConsumerOptions) bool { return o.Topic == "ws.c2" })).Return(kept, nil)
	r := s.newRegistry(nil, nil)
	r.Register("c1", pulsar.ConsumerOptions{Topic: "ws.c1"})
	r.Register("c2", pulsar.ConsumerOptions{Topic: "ws.c2"})
	ctx := context.Background()
	_, err := r.Get(ctx, "c1")
	s.Require().NoError(err)
	_, err = r.Get(ctx, "c2")
	s.Require().NoError(err)

	r.Release("c1")

	s.Equal(1, released.closeCount())
	s.Zero(kept.closeCount())
	_, err = r.Get(ctx, "c1")
	s.ErrorContains(err, "no consumer options", "a released subscription must be registered again")

	s.Require().NoError(r.Close())
	s.Equal(1, released.closeCount(), "not closed twice")
	s.Equal(1, kept.closeCount())
}

func (s *ConsumerRegistrySuite) TestReceiveReconnectsAfterUnexpectedClose() {
	first, replacement := newFakePulsarConsumer(), newFakePulsarConsumer()
	s.client.On("Subscribe", mock.Anything).Return(first, nil).Once()
	// First reconnect attempt fails while broker outage is ongoing; second succeeds.
	s.client.On("Subscribe", mock.Anything).Return(nil, errors.New("AuthorizationError: still failing")).Once()
	s.client.On("Subscribe", mock.Anything).Return(replacement, nil).Once()

	r := s.newRegistry(map[string][]pulsar.ConsumerOptions{
		"sub": {{Topic: "orders", SubscriptionName: "sub"}},
	}, ember.NopLogger)
	consumers, err := r.Get(context.Background(), "sub")
	s.Require().NoError(err)
	s.Require().Len(consumers, 1)
	c := consumers[0]

	// Simulate pulsar-client-go closing the first consumer on AuthorizationError.
	close(first.in)
	want := stubMessage{payload: []byte(`{"ok":true}`)}
	replacement.in <- want

	got, err := c.Receive(context.Background())
	s.Require().NoError(err)
	s.Equal(want.Payload(), got.Payload())
	s.Require().NoError(c.Ack(got))
	s.Equal(1, first.closeCount(), "old consumer closed on swap")
	s.Equal(1, replacement.ackCount(), "Ack routes to reconnected consumer")

	s.Require().NoError(r.Close())
	s.Equal(1, first.closeCount(), "old consumer not closed twice")
	s.Equal(1, replacement.closeCount(), "reconnected consumer closed on registry Close")
}

func (s *ConsumerRegistrySuite) TestCloseCancelsInFlightReconnect() {
	first := newFakePulsarConsumer()
	attempted := make(chan struct{}, 1)
	s.client.On("Subscribe", mock.Anything).Return(first, nil).Once()
	s.client.On("Subscribe", mock.Anything).Run(func(mock.Arguments) {
		select {
		case attempted <- struct{}{}:
		default:
		}
	}).Return(nil, errors.New("broker still down"))

	r := s.newRegistry(map[string][]pulsar.ConsumerOptions{
		"sub": {{Topic: "orders", SubscriptionName: "sub"}},
	}, ember.NopLogger)
	consumers, err := r.Get(context.Background(), "sub")
	s.Require().NoError(err)

	done := make(chan error, 1)
	go func() {
		_, err := consumers[0].Receive(context.Background())
		done <- err
	}()

	close(first.in)

	select {
	case <-attempted:
	case <-time.After(time.Second):
		s.FailNow("expected reconnect attempt")
	}

	s.Require().NoError(r.Close())

	select {
	case err := <-done:
		s.ErrorIs(err, context.Canceled)
	case <-time.After(time.Second):
		s.FailNow("Receive hung after registry Close during reconnect")
	}
}

func (s *ConsumerRegistrySuite) TestConcurrentCloseDuringSubscribeClosesNewConsumer() {
	first, leaked := newFakePulsarConsumer(), newFakePulsarConsumer()
	r := s.newRegistry(map[string][]pulsar.ConsumerOptions{
		"sub": {{Topic: "orders", SubscriptionName: "sub"}},
	}, ember.NopLogger)

	s.client.On("Subscribe", mock.Anything).Return(first, nil).Once()
	consumers, err := r.Get(context.Background(), "sub")
	s.Require().NoError(err)

	// Simulate registry Close running while Subscribe is in flight.
	s.client.On("Subscribe", mock.Anything).Run(func(mock.Arguments) {
		_ = r.Close()
	}).Return(leaked, nil).Once()

	close(first.in)
	_, err = consumers[0].Receive(context.Background())
	s.ErrorIs(err, context.Canceled)
	s.Equal(1, leaked.closeCount(), "newly created consumer closed instead of leaking")
}
