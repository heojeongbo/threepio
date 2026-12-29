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

// Handle declares that the program answers the requests to p with fn, from
// [Node.Open] until [Node.Close]. Like any other endpoint that cannot be used,
// one that cannot be served is in the error of Open. After Open there is no such
// error to come, and Handle panics.
//
// fn may be called while another call of it runs, and ctx ends when it returns, and
// when the node closes, which then waits for fn to return and for its answer to
// leave. It may use the node.
//
// An error says that there is no answer. A transport that can tells the caller
// so, and on one that cannot the caller waits until it gives up, so a refusal
// the caller should hear about belongs in the response. A response that cannot be
// encoded is such an error too, although fn has done its work by then.
// [Hooks.Failing] is told either way.
//
// A request is never handled twice by one program. Where several handle the same
// procedure, it is up to the transport whether it goes to one of them or to all.
func Handle[Req, Res any](n *Node, p Procedure[Req, Res], fn func(ctx context.Context, req *Req) (*Res, error), opts ...Option) {
	p.Procedure = true
	s := &server[Req, Res]{endpoint: newEndpoint(n, "serve", Endpoint(p), opts), fn: fn}
	s.declare(func() error {
		switch {
		case fn == nil:
			return errNoHandler
		case slices.Contains(n.served, p.Name):
			return errServed
		}
		return s.procedure()
	}, func() error {
		if err := driver.DeclareServer(n.d, s.ep, s); err != nil {
			return err
		}
		n.served = append(n.served, p.Name)
		return nil
	})
	if err := s.Err(); errors.Is(err, ErrOpened) {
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
	lost := s.lost.Load()
	select {
	case <-s.n.ready:
	case <-s.n.ctx.Done():
	}
	ctx = context.WithoutCancel(ctx) // for what it carries, and not for when it ends
	res, err := any(nil), s.n.enter()
	if err == nil {
		defer s.n.busy.Done()
		// Before the answer, since whoever gets that may ask for something else next.
		if res, err = s.handle(ctx, req); err == nil {
			s.works(&s.wrong, s.wrong.Load())
		} else {
			s.fails(&s.wrong, err)
		}
	}
	ctx, cancel := s.n.outlast(ctx)
	defer cancel()
	if err := answer(ctx, res, err); err != nil {
		s.fails(&s.lost, fmt.Errorf("answer: %w", err))
		return
	}
	// A request has come and its answer has left, so what was wrong when it came is
	// over. That says nothing about what has gone wrong since.
	s.works(&s.lost, lost)
}

// Fail implements [driver.Handler].
func (s *server[Req, Res]) Fail(err error) { s.fails(&s.lost, err) }

// Recover implements [driver.Handler].
func (s *server[Req, Res]) Recover() { s.works(&s.lost, s.lost.Load()) }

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
