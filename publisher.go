package threepio

import (
	"context"

	"github.com/heojeongbo/threepio/driver"
)

// Publisher sends messages on a topic. It is safe for concurrent use.
type Publisher[T any] struct {
	*endpoint
	publish driver.Send
}

// NewPublisher declares that the program sends on t.
func NewPublisher[T any](n *Node, t Topic[T], opts ...Option) *Publisher[T] {
	p := &Publisher[T]{}
	p.endpoint = n.declare("publish", Endpoint(t), opts, (*endpoint).unread, func(e *endpoint) (err error) {
		p.publish, err = driver.DeclarePublisher(n.d, e.ep)
		return err
	})
	return p
}

// Send sends v, and returns once the transport has taken it. That nobody
// receives it is not an error, and not something Send can know. It gives up when
// ctx ends, and when the node closes.
//
// v is the caller's again when Send returns. Messages sent by one goroutine go
// out in the order it sent them.
func (p *Publisher[T]) Send(ctx context.Context, v *T) error {
	if err := p.enter(ctx, v == nil); err != nil {
		return err
	}
	defer p.n.busy.Done()
	ctx, cancel := p.n.bind(ctx)
	defer cancel()

	if err := p.publish(ctx, v); err != nil {
		return p.wrap(p.n.because(err))
	}
	return nil
}
