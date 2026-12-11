package pulsar

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/apache/pulsar-client-go/pulsar"
)

// producer is the narrow slice of *pulsar.Producer the Publisher needs.
// Close() is void to match the SDK, so *pulsar.Producer satisfies this directly.
type producer interface {
	SendAsync(context.Context, *pulsar.ProducerMessage, func(pulsar.MessageID, *pulsar.ProducerMessage, error))
	Close()
}

// pulsarProducer adapts a raw pulsar.Producer and recreates it on the next send
// if the SDK closes it with a fatal error (e.g. ProducerClosed, TopicNotFound,
// TopicTerminated, ProducerFenced).
type pulsarProducer struct {
	client pulsar.Client
	opt    pulsar.ProducerOptions

	createMu sync.Mutex // serializes lazy recreations without blocking Close

	mu     sync.RWMutex
	inner  pulsar.Producer
	closed bool
}

func newPulsarProducer(client pulsar.Client, opt pulsar.ProducerOptions) (*pulsarProducer, error) {
	inner, err := client.CreateProducer(opt)
	if err != nil {
		return nil, err
	}
	return &pulsarProducer{
		client: client,
		opt:    opt,
		inner:  inner,
	}, nil
}

func (p *pulsarProducer) producer() (pulsar.Producer, error) {
	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return nil, pulsar.ErrProducerClosed
	}
	if p.inner != nil {
		cur := p.inner
		p.mu.RUnlock()
		return cur, nil
	}
	p.mu.RUnlock()

	p.createMu.Lock()
	defer p.createMu.Unlock()

	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return nil, pulsar.ErrProducerClosed
	}
	if p.inner != nil {
		cur := p.inner
		p.mu.RUnlock()
		return cur, nil
	}
	p.mu.RUnlock()

	next, err := p.client.CreateProducer(p.opt)
	if err != nil {
		return nil, fmt.Errorf("could not recreate producer for topic %q: %w", p.opt.Topic, err)
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		if next != nil {
			next.Close()
		}
		return nil, pulsar.ErrProducerClosed
	}
	p.inner = next
	p.mu.Unlock()
	return next, nil
}

func (p *pulsarProducer) reset(dead pulsar.Producer) {
	cleared := false
	p.mu.Lock()
	if p.inner == dead {
		p.inner = nil
		cleared = true
	}
	p.mu.Unlock()

	if cleared && dead != nil {
		dead.Close()
	}
}

func (p *pulsarProducer) SendAsync(ctx context.Context, msg *pulsar.ProducerMessage, cb func(pulsar.MessageID, *pulsar.ProducerMessage, error)) {
	cur, err := p.producer()
	if err != nil {
		cb(nil, msg, err)
		return
	}
	cur.SendAsync(ctx, msg, func(id pulsar.MessageID, m *pulsar.ProducerMessage, err error) {
		if isProducerClosed(err) {
			p.reset(cur)
		}
		cb(id, m, err)
	})
}

func (p *pulsarProducer) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	inner := p.inner
	p.inner = nil
	p.mu.Unlock()

	if inner != nil {
		inner.Close()
	}
}

func isProducerClosed(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, pulsar.ErrProducerClosed) {
		return true
	}
	var pe *pulsar.Error
	if !errors.As(err, &pe) {
		return false
	}
	switch pe.Result() {
	case pulsar.ProducerClosed,
		pulsar.AlreadyClosedError,
		pulsar.TopicNotFound,
		pulsar.TopicTerminated,
		pulsar.ProducerFenced:
		return true
	default:
		return false
	}
}

// ProducerRegistry routes event types to topics and lazily creates +
// caches one *pulsarProducer per topic. Producers for different topics are
// created concurrently.
type ProducerRegistry struct {
	client pulsar.Client
	routes map[string]string // eventType -> topic

	mu        sync.Mutex
	producers map[string]*producerEntry // topic -> producer
}

// producerEntry is one topic's producer; ready closes once creation finished,
// after which p and err are fixed.
type producerEntry struct {
	ready chan struct{}
	p     producer
	err   error
}

func NewProducerRegistry(client pulsar.Client, routes map[string]string) *ProducerRegistry {
	return &ProducerRegistry{
		client:    client,
		routes:    routes,
		producers: map[string]*producerEntry{},
	}
}

// Get ignores ctx: the pulsar-client-go CreateProducer API takes only
// options, so there is nothing to thread it into. The parameter is kept for
// interface symmetry and forward compatibility.
func (r *ProducerRegistry) Get(_ context.Context, eventType string) (producer, error) {
	topic, ok := r.routes[eventType]
	if !ok {
		return nil, fmt.Errorf("no topic configured for event type %q", eventType)
	}

	r.mu.Lock()
	e, ok := r.producers[topic]
	if ok {
		r.mu.Unlock()
		<-e.ready
		return e.p, e.err
	}
	e = &producerEntry{ready: make(chan struct{})}
	r.producers[topic] = e
	r.mu.Unlock()

	// Created outside the lock: a slow topic must not hold up the other topics' sends.
	opt := pulsar.ProducerOptions{
		Topic:              topic,
		BatcherBuilderType: pulsar.KeyBasedBatchBuilder,
		MessageRouter:      route,
	}
	e.p, e.err = newPulsarProducer(r.client, opt)
	if e.err != nil {
		e.err = fmt.Errorf("could not create producer for topic %q: %w", topic, e.err)
		r.mu.Lock()
		delete(r.producers, topic) // the next Get retries
		r.mu.Unlock()
	}
	close(e.ready)
	return e.p, e.err
}

func (r *ProducerRegistry) Close() error {
	r.mu.Lock()
	entries := r.producers
	r.producers = map[string]*producerEntry{}
	r.mu.Unlock()
	for _, e := range entries {
		<-e.ready
		if e.err == nil && e.p != nil {
			e.p.Close()
		}
	}
	return nil
}
