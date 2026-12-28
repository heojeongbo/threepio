package threepio

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/heojeongbo/threepio/driver"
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
//   - [ErrNotSent]: nobody got it, and nobody will. Calling again is safe.
//   - [ErrNoAnswer]: it was sent, and nobody knows whether it was acted on. The
//     error also wraps why the wait ended, such as [context.DeadlineExceeded] or the
//     cause of ctx. If that is the error of another request, it still is this one
//     that was sent.
//   - [ErrRefused]: the other side answered with an error.
//   - Any other: the transport failed, and as far as the program can tell the
//     request may have been acted on.
//
// Nothing is ever sent twice on the program's behalf, nor kept until there is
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

	res := new(Res)
	err := c.call(ctx, req, res)
	switch {
	case err == nil:
		return res, nil
	case ctx.Err() != nil && errors.Is(err, ctx.Err()) && !errors.Is(err, ErrNotSent):
		return nil, c.wrap(fmt.Errorf("%w: %w", ErrNoAnswer, reason{context.Cause(ctx)}))
	default:
		return nil, c.wrap(c.n.because(err))
	}
}
