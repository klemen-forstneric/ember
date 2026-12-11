package pulsar

import (
	"context"
	"errors"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/stretchr/testify/mock"
)

// mockPulsarClient
type mockPulsarClient struct {
	mock.Mock
}

func (m *mockPulsarClient) CreateProducer(opts pulsar.ProducerOptions) (pulsar.Producer, error) {
	args := m.Called(opts)
	var p pulsar.Producer
	if v := args.Get(0); v != nil {
		p = v.(pulsar.Producer)
	}
	return p, args.Error(1)
}

func (m *mockPulsarClient) Subscribe(opts pulsar.ConsumerOptions) (pulsar.Consumer, error) {
	args := m.Called(opts)
	var c pulsar.Consumer
	if v := args.Get(0); v != nil {
		c = v.(pulsar.Consumer)
	}
	return c, args.Error(1)
}

func (m *mockPulsarClient) CreateReader(opts pulsar.ReaderOptions) (pulsar.Reader, error) {
	args := m.Called(opts)
	var r pulsar.Reader
	if v := args.Get(0); v != nil {
		r = v.(pulsar.Reader)
	}
	return r, args.Error(1)
}

func (m *mockPulsarClient) CreateTableView(opts pulsar.TableViewOptions) (pulsar.TableView, error) {
	args := m.Called(opts)
	var v pulsar.TableView
	if got := args.Get(0); got != nil {
		v = got.(pulsar.TableView)
	}
	return v, args.Error(1)
}

func (m *mockPulsarClient) TopicPartitions(topic string) ([]string, error) {
	args := m.Called(topic)
	var parts []string
	if v := args.Get(0); v != nil {
		parts = v.([]string)
	}
	return parts, args.Error(1)
}

func (m *mockPulsarClient) NewTransaction(d time.Duration) (pulsar.Transaction, error) {
	args := m.Called(d)
	var tx pulsar.Transaction
	if v := args.Get(0); v != nil {
		tx = v.(pulsar.Transaction)
	}
	return tx, args.Error(1)
}

func (m *mockPulsarClient) Close() {
	m.Called()
}

func (m *mockPulsarClient) createProducerOptions() []pulsar.ProducerOptions {
	var out []pulsar.ProducerOptions
	for _, c := range m.Calls {
		if c.Method == "CreateProducer" {
			out = append(out, c.Arguments.Get(0).(pulsar.ProducerOptions))
		}
	}
	return out
}

// mockProducer is a testify mock for the producer interface. SendAsync invokes
// the callback synchronously (as the SDK does) with the configured send error
// (Return arg 0), so the Publisher observes success or failure through it.
type mockProducer struct {
	mock.Mock
}

func (m *mockProducer) SendAsync(ctx context.Context, msg *pulsar.ProducerMessage, cb func(pulsar.MessageID, *pulsar.ProducerMessage, error)) {
	args := m.Called(ctx, msg, cb)
	cb(nil, msg, args.Error(0))
}

func (m *mockProducer) Close() {
	m.Called()
}

// sent flattens every ProducerMessage passed to SendAsync, in call order.
func (m *mockProducer) sent() []*pulsar.ProducerMessage {
	var out []*pulsar.ProducerMessage
	for _, c := range m.Calls {
		if c.Method == "SendAsync" {
			out = append(out, c.Arguments.Get(1).(*pulsar.ProducerMessage))
		}
	}
	return out
}

// mockProducerRegistry is a testify mock for the producerRegistry interface.
type mockProducerRegistry struct {
	mock.Mock
}

func (m *mockProducerRegistry) Get(ctx context.Context, eventType string) (producer, error) {
	args := m.Called(ctx, eventType)
	var p producer
	if v := args.Get(0); v != nil {
		p = v.(producer)
	}
	return p, args.Error(1)
}

func (m *mockProducerRegistry) Close() error {
	return m.Called().Error(0)
}

// mockConsumer is a testify mock for the consumer interface. Receive is
// channel-backed: tests push onto in to drive delivery, and closing in makes
// Receive return receiveErr (defaulting to a closed-consumer error).
type mockConsumer struct {
	mock.Mock
	in         chan pulsar.Message
	receiveErr error
}

func newMockConsumer() *mockConsumer {
	return &mockConsumer{
		in:         make(chan pulsar.Message, 8),
		receiveErr: errors.New("consumer closed"),
	}
}

func (m *mockConsumer) Receive(ctx context.Context) (pulsar.Message, error) {
	select {
	case msg, ok := <-m.in:
		if !ok {
			return nil, m.receiveErr
		}
		return msg, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (m *mockConsumer) Ack(msg pulsar.Message) error {
	return m.Called(msg).Error(0)
}

func (m *mockConsumer) Nack(msg pulsar.Message) {
	m.Called(msg)
}

func (m *mockConsumer) Close() {
	m.Called()
}

func (m *mockConsumer) MaxDeliveries() (int, bool) {
	args := m.Called()
	return args.Int(0), args.Bool(1)
}

// callCount reports how many times method was invoked. Safe to read once the
// subscriber goroutines have stopped (after Stop).
func (m *mockConsumer) callCount(method string) int {
	n := 0
	for _, c := range m.Calls {
		if c.Method == method {
			n++
		}
	}
	return n
}

// mockConsumerRegistry is a testify mock for the consumerRegistry interface.
type mockConsumerRegistry struct {
	mock.Mock
}

func (m *mockConsumerRegistry) Get(ctx context.Context, subscription string) ([]consumer, error) {
	args := m.Called(ctx, subscription)
	var cs []consumer
	if v := args.Get(0); v != nil {
		cs = v.([]consumer)
	}
	return cs, args.Error(1)
}

func (m *mockConsumerRegistry) Release(subscription string) {
	m.Called(subscription)
}

func (m *mockConsumerRegistry) Close() error {
	return m.Called().Error(0)
}

// partitions is the metadata of a topic with that many partitions.
type partitions uint32

func (p partitions) NumPartitions() uint32 { return uint32(p) }
