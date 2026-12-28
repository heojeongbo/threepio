package threepio

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/heojeongbo/threepio/driver"
)

var (
	errNoHandler  = errors.New("there is no handler")
	errServed     = errors.New("the node already has a handler for it")
	errNoResponse = errors.New("the handler returned neither a response nor an error")
)

// Handle declares that the program answers the requests to s with fn, from
// [Node.Open] until [Node.Close]. Like any other endpoint that cannot be used,
// one that cannot be served is in the error of Open. After Open there is no such
// error to come, and Handle panics.
//
// fn may be called while another call of it runs, and ctx ends when the node
// closes, which then waits for fn to return and for its answer to leave. It may
// use the node.
//
// An error says that there is no answer. A transport that can tells the caller
// so, and on one that cannot the caller waits until it gives up, so a refusal
// the caller should hear about belongs in the response. [Hooks.Failing] is told
// either way.
//
// Where several programs handle the same service, it is up to the transport
// whether a request goes to one of them or to all.
func Handle[Req, Res any](n *Node, s Service[Req, Res], fn func(ctx context.Context, req *Req) (*Res, error), opts ...Option) {
	check := func(e *endpoint) error {
		switch {
		case fn == nil:
			return errNoHandler
		case slices.Contains(n.served, s.Name):
			return errServed
		}
		return e.unread()
	}
	e := n.declare("serve", Endpoint(s), opts, check, func(e *endpoint) error {
		if err := driver.DeclareServer(n.d, e.ep, &server[Req, Res]{endpoint: e, fn: fn}); err != nil {
			return err
		}
		n.served = append(n.served, s.Name)
		return nil
	})
	if err := e.Err(); errors.Is(err, ErrOpened) {
		panic(err)
	}
}

// server is what the driver knows of a handler.
type server[Req, Res any] struct {
	*endpoint
	fn func(ctx context.Context, req *Req) (*Res, error)
}

// Handle implements [driver.Handler]. The node counts it until the answer is out,
// and only then closes the driver.
func (s *server[Req, Res]) Handle(ctx context.Context, req driver.Message, answer driver.Answer) {
	select {
	case <-s.n.ready:
	case <-s.n.ctx.Done():
	}
	ctx = context.WithoutCancel(ctx) // for what it carries, and not for when it ends
	res, err := any(nil), s.n.enter()
	if err == nil {
		defer s.n.busy.Done()
		if res, err = s.handle(ctx, req); err == nil {
			s.works()
		} else {
			s.fails(err)
		}
	}
	ctx, cancel := s.n.outlast(ctx)
	defer cancel()
	if err := answer(ctx, res, err); err != nil {
		s.fails(fmt.Errorf("answer: %w", err))
	}
}

// Fail implements [driver.Handler].
func (s *server[Req, Res]) Fail(err error) { s.fails(err) }

// handle has fn answer one request. res is nil if there is an error.
func (s *server[Req, Res]) handle(ctx context.Context, m driver.Message) (res any, err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// It does not say why it ends. fn may use another node with it, and that one is
	// not closed.
	defer context.AfterFunc(s.n.ctx, cancel)()

	req := new(Req)
	if err := m.Decode(req); err != nil {
		return nil, fmt.Errorf("decode the request: %w", err)
	}
	answer, err := s.fn(ctx, req)
	switch {
	case err != nil:
		return nil, err
	case answer == nil:
		return nil, errNoResponse
	}
	return answer, nil
}
