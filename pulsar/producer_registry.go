package pulsar

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/apache/pulsar-client-go/pulsar"
)

// pulsarProducer
type pulsarProducer struct {
	client pulsar.Client
	opt    pulsar.ProducerOptions

	recreateMu sync.Mutex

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

//nolint:ireturn // the Pulsar client only exposes an interface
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

	p.recreateMu.Lock()
	defer p.recreateMu.Unlock()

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
	fatal := []pulsar.Result{
		pulsar.ProducerClosed,
		pulsar.AlreadyClosedError,
		pulsar.TopicNotFound,
		pulsar.TopicTerminated,
		pulsar.ProducerFenced,
	}
	if e, ok := errors.AsType[*pulsar.Error](err); ok && slices.Contains(fatal, e.Result()) {
		return true
	}
	return errors.Is(err, pulsar.ErrProducerClosed)
}

// ProducerRegistry
type ProducerRegistry struct {
	client pulsar.Client
	routes map[string]string

	mu        sync.Mutex
	producers map[string]*producerEntry
}

// producerEntry
type producerEntry struct {
	ready chan struct{}
	p     *pulsarProducer
	err   error
}

func NewProducerRegistry(client pulsar.Client, routes map[string]string) *ProducerRegistry {
	return &ProducerRegistry{
		client:    client,
		routes:    routes,
		producers: map[string]*producerEntry{},
	}
}

func (r *ProducerRegistry) Get(ctx context.Context, eventType string) (*pulsarProducer, error) {
	topic, ok := r.routes[eventType]
	if !ok {
		return nil, fmt.Errorf("no topic configured for event type %q", eventType)
	}

	r.mu.Lock()
	e, ok := r.producers[topic]
	if !ok {
		e = &producerEntry{ready: make(chan struct{})}
		r.producers[topic] = e
		go r.create(topic, e)
	}
	r.mu.Unlock()

	select {
	case <-e.ready:
		return e.p, e.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (r *ProducerRegistry) create(topic string, e *producerEntry) {
	defer close(e.ready)

	p, err := newPulsarProducer(r.client, pulsar.ProducerOptions{
		Topic:              topic,
		BatcherBuilderType: pulsar.KeyBasedBatchBuilder,
		MessageRouter:      route,
	})
	if err != nil {
		e.err = fmt.Errorf("could not create producer for topic %q: %w", topic, err)
		r.mu.Lock()
		delete(r.producers, topic)
		r.mu.Unlock()
		return
	}
	e.p = p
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
