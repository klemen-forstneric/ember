package pulsar

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/klemen-forstneric/ember"
)

// Subscriber is the Pulsar implementation of ember.Source. It resolves a
// subscription name to one or more consumers via the registry and fans their
// messages into a single channel.
var (
	_ ember.Source       = (*Subscriber)(nil)
	_ ember.Unsubscriber = (*Subscriber)(nil)
)

// consumerRegistry resolves the consumers for a subscription name (fan-in:
// one subscription may map to several consumers). Get returns an error for an
// unknown subscription.
type consumerRegistry interface {
	Get(ctx context.Context, subscription string) ([]consumer, error)
	Release(subscription string)
	Close() error
}

type Subscriber struct {
	registry consumerRegistry
	logger   ember.LoggerCtx

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu   sync.Mutex
	subs map[string]*subscription
}

// subscription is one name's pumps; canceling ctx stops them and closes its channel.
type subscription struct {
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func NewSubscriber(r consumerRegistry, l ember.LoggerCtx) *Subscriber {
	ctx, cancel := context.WithCancel(context.Background())
	return &Subscriber{
		registry: r,
		logger:   l,
		ctx:      ctx,
		cancel:   cancel,
		subs:     map[string]*subscription{},
	}
}

func (s *Subscriber) Subscribe(ctx context.Context, name string) (<-chan ember.AckableEventEnvelope, error) {
	s.mu.Lock()
	if _, ok := s.subs[name]; ok {
		s.mu.Unlock()
		return nil, fmt.Errorf("already subscribed to %q", name)
	}
	subCtx, subCancel := context.WithCancel(s.ctx)
	sub := &subscription{ctx: subCtx, cancel: subCancel}
	s.subs[name] = sub
	s.mu.Unlock()

	consumers, err := s.registry.Get(ctx, name)
	if err != nil {
		subCancel()
		s.mu.Lock()
		delete(s.subs, name)
		s.mu.Unlock()
		return nil, err
	}

	out := make(chan ember.AckableEventEnvelope)

	for _, c := range consumers {
		s.wg.Add(1)
		sub.wg.Add(1)
		go func(c consumer) {
			defer s.wg.Done()
			defer sub.wg.Done()

			for {
				// Receive retries unexpected broker closes indefinitely; an error
				// only occurs when this subscription or registry is shut down.
				msg, err := c.Receive(sub.ctx)
				if err != nil {
					return
				}

				var m message
				if err := json.Unmarshal(msg.Payload(), &m); err != nil {
					s.logger.Error(ctx, "Could not unmarshal the message", err)
					c.Nack(msg)
					continue
				}

				metadata := m.Metadata
				if metadata == nil {
					metadata = make(ember.Metadata)
				}

				metadata[MetadataKeyCorrelationID] = m.CorrelationID
				metadata[ember.MetadataKeyCurrentDelivery] = int(msg.RedeliveryCount() + 1)
				if v, ok := c.MaxDeliveries(); ok {
					metadata[ember.MetadataKeyMaxDeliveries] = v
				}

				envelope := ember.AckableEventEnvelope{
					EventEnvelope: ember.EventEnvelope{
						ID:          m.ID,
						EntityID:    m.EntityID,
						OrderingKey: msg.Key(),
						Event: &ember.MarshaledEvent{
							Type: m.Type,
							Data: m.Data,
						},
						Metadata:  metadata,
						Timestamp: m.PublishedAt,
					},
					Ack: func() {
						if err := c.Ack(msg); err != nil {
							s.logger.Error(ctx, "Could not acknowledge the event", err)
						}
					},
					Nack: func() { c.Nack(msg) },
				}

				select {
				case out <- envelope:
				case <-sub.ctx.Done():
					return
				}
			}
		}(c)
	}

	// Closing the channel tells the consumer reading it that the subscription ended.
	go func() {
		sub.wg.Wait()
		close(out)
	}()

	return out, nil
}

// Unsubscribe stops one subscription's delivery, closes its channel and releases its consumers.
func (s *Subscriber) Unsubscribe(name string) error {
	s.mu.Lock()
	sub, ok := s.subs[name]
	delete(s.subs, name)
	s.mu.Unlock()
	if !ok {
		return fmt.Errorf("not subscribed to %q", name)
	}

	sub.cancel()
	sub.wg.Wait() // the pumps stop reading before their consumers close
	s.registry.Release(name)
	return nil
}

func (s *Subscriber) Stop() {
	ctx := context.Background()

	s.cancel()
	s.wg.Wait()
	if err := s.registry.Close(); err != nil {
		s.logger.Error(ctx, "Could not close consumer registry", err)
	}
}
