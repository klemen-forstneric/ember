package ember

import (
	"context"
	"errors"
	"fmt"
)

// IDer
type IDer interface {
	ID() string
}

// Publisher
type Publisher struct {
	builder  envelopeBuilder
	listed   map[string]*PublisherOption
	unlisted *PublisherOption
}

func NewPublisher(i IDer, mg MetadataGetter, m EventMarshaler, opts ...PublisherOption) *Publisher {
	if len(opts) == 0 {
		panic("ember: a Publisher needs a delivery guarantee") //nolint:no-panic // wiring mistake at startup
	}
	o := options(opts)
	return &Publisher{
		builder: envelopeBuilder{
			ider:      i,
			metadata:  mg,
			marshaler: m,
		},
		listed:   o.Listed(),
		unlisted: o.Unlisted(),
	}
}

//nolint:method-visibility // internal step shared with the saver
func (p *Publisher) stage(ctx context.Context, events []staged) (delivery, error) {
	if len(events) == 0 {
		return nil, nil
	}

	envelopes, err := p.builder.Build(ctx, events)
	if err != nil {
		return nil, err
	}
	var order []*PublisherOption
	groups := map[*PublisherOption][]EventEnvelope{}
	for i, e := range events {
		o, err := p.option(e.event)
		if err != nil {
			return nil, err
		}
		if _, seen := groups[o]; !seen {
			order = append(order, o)
		}
		groups[o] = append(groups[o], envelopes[i])
	}

	var deliveries []delivery
	for _, o := range order {
		d, err := o.guarantee.stage(ctx, groups[o])
		if err != nil {
			return nil, err
		}
		if d != nil {
			deliveries = append(deliveries, d)
		}
	}

	if len(deliveries) == 0 {
		return nil, nil
	}
	return func(ctx context.Context) error {
		var errs []error
		for _, d := range deliveries {
			errs = append(errs, d(ctx))
		}
		return errors.Join(errs...)
	}, nil
}

func (p *Publisher) Publish(ctx context.Context, events ...Event) error {
	st := make([]staged, 0, len(events))
	for i, e := range events {
		st = append(st, staged{
			event: e,
			index: i,
		})
	}

	d, err := p.stage(ctx, st)
	if err != nil {
		return err
	}
	if d == nil {
		return nil
	}
	return d(ctx)
}

func (p *Publisher) option(e Event) (*PublisherOption, error) {
	if o, ok := p.listed[e.Type()]; ok {
		return o, nil
	}
	if p.unlisted == nil {
		return nil, fmt.Errorf("%w: %s", ErrNoGuarantee, e.Type())
	}
	return p.unlisted, nil
}

// options
type options []PublisherOption

func (o options) Listed() map[string]*PublisherOption {
	out := map[string]*PublisherOption{}
	for i := range o {
		for _, e := range o[i].events {
			if _, twice := out[e.Type()]; twice {
				panic(fmt.Sprintf("ember: event %s has two delivery guarantees", e.Type())) //nolint:no-panic // wiring mistake at startup
			}
			out[e.Type()] = &o[i]
		}
	}
	return out
}

func (o options) Unlisted() *PublisherOption {
	var out *PublisherOption
	for i := range o {
		if len(o[i].events) > 0 {
			continue
		}
		if out != nil {
			panic("ember: two delivery guarantees cover every unlisted event") //nolint:no-panic // wiring mistake at startup
		}
		out = &o[i]
	}
	return out
}
