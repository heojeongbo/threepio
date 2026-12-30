package threepio

import (
	"cmp"
	"context"
	"errors"

	"github.com/heojeongbo/threepio/driver"
)

// Publisher sends messages on a topic. It is safe for concurrent use.
type Publisher[T any] struct {
	*endpoint
	publish driver.Send
}

// NewPublisher declares that the program sends on t.
func NewPublisher[T any](n *Node, t Topic[T], opts ...Option) *Publisher[T] {
	p := &Publisher[T]{endpoint: newEndpoint(n, "publish", Endpoint(t), opts)}
	p.declare(func() error { return cmp.Or(p.topic(), p.unread()) }, func() (err error) {
		p.publish, err = driver.DeclarePublisher(n.d, p.ep)
		return err
	})
	return p
}

// Send sends v, and returns once the transport has taken it. That nobody
// receives it is not an error, and not something Send can know. It gives up when
// ctx ends, and when the node closes.
//
// An error that is [ErrNotSent] says that nobody gets v. With any other it may have left.
// On a retained topic it is no error that there is no connection: v leaves once there is
// one, and if there never is, only [Node.Close] says so.
//
// v is the caller's again when Send returns. Messages sent by one goroutine go
// out in the order it sent them. Whether a program that reads the topic as well hears
// its own is up to the transport.
func (p *Publisher[T]) Send(ctx context.Context, v *T) error {
	if err := p.enter(ctx, v == nil); err != nil {
		return err
	}
	defer p.n.busy.Done()
	ctx, cancel := p.n.bind(ctx)
	defer cancel()

	if err := p.publish(ctx, v); err != nil {
		// Nobody refuses a message or fails to answer it, so an error that says so is about
		// something else.
		is := error(nil)
		if errors.Is(err, ErrNotSent) {
			is = ErrNotSent
		}
		return p.wrap(outcome{p.n.because(err), is})
	}
	return nil
}
