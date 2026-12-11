package pulsar

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/cenkalti/backoff/v7"
	"github.com/klemen-forstneric/ember"
)

const (
	defaultReconnectInitialDelay = 1 * time.Second
	defaultReconnectMaxDelay     = 30 * time.Second
)

// consumer is the slice of *pulsar.Consumer the Subscriber needs, plus
// MaxDeliveries (the per-consumer retry budget the Subscriber stamps onto
// events). The registry, not the Subscriber, interprets the Pulsar DLQ config
// and supervises unexpected broker closes.
type consumer interface {
	Receive(context.Context) (pulsar.Message, error)
	Ack(pulsar.Message) error
	Nack(pulsar.Message)
	Close()
	MaxDeliveries() (int, bool)
}

// closeLogInterceptor logs the underlying broker/SDK cause when pulsar-client-go
// closes a consumer internally (err != nil), e.g. on a transient
// AuthorizationError during a broker outage. User-initiated Close passes nil.
type closeLogInterceptor struct {
	topic        string
	subscription string
	logger       ember.LoggerCtx
}

func (*closeLogInterceptor) BeforeConsume(pulsar.ConsumerMessage)                   {}
func (*closeLogInterceptor) OnAcknowledge(pulsar.Consumer, pulsar.MessageID)        {}
func (*closeLogInterceptor) OnNegativeAcksSend(pulsar.Consumer, []pulsar.MessageID) {}

func (i *closeLogInterceptor) OnConsumerClose(_ pulsar.Consumer, err error) {
	if err != nil {
		i.logger.Error(context.Background(), "Pulsar consumer closed unexpectedly", err,
			"topic", i.topic, "subscription", i.subscription)
	}
}

var (
	_ pulsar.ConsumerInterceptor      = (*closeLogInterceptor)(nil)
	_ pulsar.ConsumerCloseInterceptor = (*closeLogInterceptor)(nil)
)

// pulsarConsumer adapts a raw pulsar.Consumer to the consumer interface and
// recreates it with exponential backoff if the SDK closes it unexpectedly
// (pulsar-client-go treats AuthorizationError during reconnect as fatal and
// closes the consumer without closing Chan()).
type pulsarConsumer struct {
	client        pulsar.Client
	opt           pulsar.ConsumerOptions
	logger        ember.LoggerCtx
	maxDeliveries int
	capped        bool

	reconnectMaxDelay time.Duration
	bo                *backoff.ExponentialBackOff
	connectedAt       time.Time

	ctx    context.Context
	cancel context.CancelFunc

	mu     sync.RWMutex
	inner  pulsar.Consumer
	closed bool
}

func newPulsarConsumer(
	client pulsar.Client,
	opt pulsar.ConsumerOptions,
	logger ember.LoggerCtx,
	initialDelay, maxDelay time.Duration,
) (*pulsarConsumer, error) {
	// MaxDeliveries is 1-based (same scale as the Subscriber's
	// current_delivery), so it equals the broker's delivery cap before DLQ.
	// With no DLQ there is no cap at all — flag it so the Subscriber omits
	// max_deliveries rather than fabricating a finite bound.
	maxDeliveries, capped := 0, false
	if opt.DLQ != nil {
		maxDeliveries, capped = int(opt.DLQ.MaxDeliveries), true
	}

	bo := backoff.NewExponentialBackOff()
	bo.InitialInterval = initialDelay
	bo.MaxInterval = maxDelay

	ctx, cancel := context.WithCancel(context.Background())
	c := &pulsarConsumer{
		client:            client,
		opt:               opt,
		logger:            logger,
		maxDeliveries:     maxDeliveries,
		capped:            capped,
		reconnectMaxDelay: maxDelay,
		bo:                bo,
		connectedAt:       time.Now(),
		ctx:               ctx,
		cancel:            cancel,
	}

	inner, err := c.subscribe()
	if err != nil {
		cancel()
		return nil, err
	}
	c.inner = inner
	return c, nil
}

func (c *pulsarConsumer) subscribe() (pulsar.Consumer, error) {
	opt := c.opt
	opt.Interceptors = append(pulsar.ConsumerInterceptors(nil), c.opt.Interceptors...)
	opt.Interceptors = append(opt.Interceptors, &closeLogInterceptor{
		topic:        c.opt.Topic,
		subscription: c.opt.SubscriptionName,
		logger:       c.logger,
	})
	return c.client.Subscribe(opt)
}

func (c *pulsarConsumer) MaxDeliveries() (int, bool) { return c.maxDeliveries, c.capped }

func (c *pulsarConsumer) current() pulsar.Consumer {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.inner
}

func (c *pulsarConsumer) Receive(ctx context.Context) (pulsar.Message, error) {
	recvCtx, stop := context.WithCancel(ctx)
	defer stop()
	stopWatch := context.AfterFunc(c.ctx, stop)
	defer stopWatch()

	for {
		cur := c.current()
		if cur == nil {
			return nil, context.Canceled
		}

		msg, err := cur.Receive(recvCtx)
		if err == nil {
			c.bo.Reset()
			return msg, nil
		}
		if recvCtx.Err() != nil {
			return nil, recvCtx.Err()
		}

		if time.Since(c.connectedAt) >= c.reconnectMaxDelay {
			c.bo.Reset()
		}
		if err := c.reconnect(recvCtx); err != nil {
			return nil, err
		}
	}
}

func (c *pulsarConsumer) reconnect(ctx context.Context) error {
	for {
		timer := time.NewTimer(c.bo.NextBackOff())
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}

		next, err := c.subscribe()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			c.logger.Error(ctx, "Could not recreate Pulsar consumer, retrying", err,
				"topic", c.opt.Topic, "subscription", c.opt.SubscriptionName)
			continue
		}

		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			next.Close()
			return context.Canceled
		}
		old := c.inner
		c.inner = next
		c.mu.Unlock()

		if old != nil {
			old.Close()
		}
		c.connectedAt = time.Now()
		c.logger.Info(ctx, "Pulsar consumer reconnected",
			"topic", c.opt.Topic, "subscription", c.opt.SubscriptionName)
		return nil
	}
}

func (c *pulsarConsumer) Ack(msg pulsar.Message) error {
	if cur := c.current(); cur != nil {
		return cur.Ack(msg)
	}
	return nil
}

func (c *pulsarConsumer) Nack(msg pulsar.Message) {
	if cur := c.current(); cur != nil {
		cur.Nack(msg)
	}
}

func (c *pulsarConsumer) Close() {
	c.cancel()
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	inner := c.inner
	c.inner = nil
	c.mu.Unlock()

	if inner != nil {
		inner.Close()
	}
}

// ConsumerRegistry maps a subscription name to one or more consumers,
// created eagerly from the configured pulsar.ConsumerOptions on Get.
// Subscriptions can also be registered and released at runtime.
type ConsumerRegistry struct {
	client pulsar.Client
	logger ember.LoggerCtx

	reconnectInitialDelay time.Duration
	reconnectMaxDelay     time.Duration

	mu        sync.Mutex
	config    map[string][]pulsar.ConsumerOptions
	consumers map[string][]consumer // subscription -> consumers
}

func NewConsumerRegistry(
	client pulsar.Client,
	config map[string][]pulsar.ConsumerOptions,
	logger ember.LoggerCtx,
) *ConsumerRegistry {
	if config == nil {
		config = map[string][]pulsar.ConsumerOptions{}
	}
	if logger == nil {
		logger = ember.NopLogger
	}
	return &ConsumerRegistry{
		client:                client,
		logger:                logger,
		reconnectInitialDelay: defaultReconnectInitialDelay,
		reconnectMaxDelay:     defaultReconnectMaxDelay,
		config:                config,
		consumers:             map[string][]consumer{},
	}
}

// Register adds a subscription's consumer options at runtime.
func (r *ConsumerRegistry) Register(subscription string, opts ...pulsar.ConsumerOptions) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.config[subscription] = opts
}

// Release closes a subscription's consumers and forgets the subscription.
func (r *ConsumerRegistry) Release(subscription string) {
	r.mu.Lock()
	consumers := r.consumers[subscription]
	delete(r.consumers, subscription)
	delete(r.config, subscription)
	r.mu.Unlock()
	for _, c := range consumers {
		c.Close()
	}
}

// Get ignores ctx for the same reason as ProducerRegistry.Get: the
// pulsar-client-go Subscribe API takes only options.
func (r *ConsumerRegistry) Get(_ context.Context, subscription string) ([]consumer, error) {
	r.mu.Lock()
	opts, ok := r.config[subscription]
	r.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("no consumer options configured for subscription %q", subscription)
	}

	consumers := make([]consumer, 0, len(opts))
	committed := false
	defer func() {
		if !committed {
			for _, c := range consumers {
				c.Close()
			}
		}
	}()

	for _, opt := range opts {
		c, err := newPulsarConsumer(r.client, opt, r.logger, r.reconnectInitialDelay, r.reconnectMaxDelay)
		if err != nil {
			return nil, fmt.Errorf("could not create consumer for subscription %q: %w", subscription, err)
		}
		consumers = append(consumers, c)
	}

	r.mu.Lock()
	r.consumers[subscription] = append(r.consumers[subscription], consumers...)
	committed = true
	r.mu.Unlock()

	return consumers, nil
}

func (r *ConsumerRegistry) Close() error {
	r.mu.Lock()
	all := r.consumers
	r.consumers = map[string][]consumer{}
	r.mu.Unlock()

	for _, consumers := range all {
		for _, c := range consumers {
			c.Close()
		}
	}
	return nil
}
