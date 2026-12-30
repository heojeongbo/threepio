package threepio

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/internal/leaving"
)

var errTimeout = errors.New("a call needs a timeout")

// Client calls a procedure. It is safe for concurrent use.
type Client[Req, Res any] struct {
	*endpoint
	call    driver.Call
	timeout time.Duration
}

// NewClient declares that the program calls p, and waits for an answer no
// longer than timeout.
//
// The timeout is not optional because the caller's context often has none, and
// on many transports a procedure nobody serves is not an error but silence.
func NewClient[Req, Res any](n *Node, p Procedure[Req, Res], timeout time.Duration, opts ...Option) *Client[Req, Res] {
	p.Procedure = true
	c := &Client[Req, Res]{endpoint: newEndpoint(n, "call", Endpoint(p), opts), timeout: timeout}
	c.declare(func() error {
		if timeout <= 0 {
			return errTimeout
		}
		return c.procedure()
	}, func() (err error) {
		c.call, err = driver.DeclareCaller(n.d, c.ep)
		return err
	})
	return c
}

// Call sends req and returns the answer to it. It waits until ctx ends or the
// client's timeout has passed, whichever is first.
//
// What an error says about the request decides what may be done next:
//
//   - [ErrNotSent]: nobody got it, and nobody will. Calling again is safe. It is [ErrUnserved]
//     as well if that is because nobody serves the procedure.
//   - [ErrNoAnswer]: it was sent, and nobody knows whether it was acted on. The
//     error also wraps why the wait ended, such as [context.DeadlineExceeded] or the
//     cause of ctx. If that is the error of another request, it still is this one
//     that was sent.
//   - [ErrRefused]: the other side answered with an error.
//   - Any other: the transport failed, or the answer to it cannot be decoded. As far
//     as the program can tell the request may have been acted on.
//
// It is never two of these, whatever else is in it.
//
// No request is ever sent twice on the program's behalf, nor kept until there is
// somebody to take it.
func (c *Client[Req, Res]) Call(ctx context.Context, req *Req) (*Res, error) {
	if err := c.enter(ctx, req == nil); err != nil {
		return nil, err
	}
	defer c.n.busy.Done()
	ctx, cancel := c.n.bind(ctx)
	defer cancel()
	ctx, expire := context.WithTimeout(ctx, c.timeout)
	defer expire()

	answer, err := c.call(ctx, req)
	if err != nil {
		return nil, c.wrap(c.n.became(ctx, err))
	}
	res := new(Res)
	if err := answer.Decode(res); err != nil {
		return nil, c.wrap(outcome{fmt.Errorf("decode the answer: %w", err), nil})
	}
	return res, nil
}

// CallThrough is [Client.Call] for a request that cannot be taken back once it has left, such as one that
// has a machine begin something. If ctx ends before that, nothing leaves, and the error is [ErrNotSent].
// If it ends later, CallThrough goes on waiting and returns what became of the request. Then only the
// answer ends that, or the client's timeout, or the node as it closes.
//
// It takes a driver that says when a request leaves, with [driver.Leaving]. With any other it does what
// Call does.
func (c *Client[Req, Res]) CallThrough(ctx context.Context, req *Req) (*Res, error) {
	ctx, release := leaving.Until(ctx)
	defer release()
	return c.Call(ctx, req)
}

// became returns the error of a request as the one thing it says of that. A driver that
// says that it was refused, and that it was not sent, is believed the first, which does not
// invite to ask again. That no answer came counts only by itself: beside one of these it is
// about another request.
func (n *Node) became(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, ErrRefused):
		return outcome{n.because(err), ErrRefused}
	case errors.Is(err, ErrNotSent):
		return outcome{n.because(err), ErrNotSent}
	case ctx.Err() != nil && errors.Is(err, ctx.Err()):
		return outcome{fmt.Errorf("%w: %w", ErrNoAnswer, context.Cause(ctx)), ErrNoAnswer}
	default: // nobody knows, or a layer has given up on it and says so
		return n.because(err)
	}
}
