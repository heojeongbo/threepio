package threepio

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/heojeongbo/threepio/driver"
)

var (
	errNoHandler  = errors.New("there is no handler")
	errServed     = errors.New("the node already has a handler for it")
	errNoResponse = errors.New("the handler returned neither a response nor an error")
)

// Handle declares that the program answers the requests to p with fn, from
// [Node.Open] until [Node.Close]. Like any other endpoint that the transport cannot do,
// one that cannot be served is in the error of Open. After Open there is no such
// error to come, and Handle panics. After Close it does nothing.
//
// fn may be called while another call of it runs, and ctx ends when it returns, and
// when the node closes. Close then waits for fn to return and for its answer to leave,
// for which it has a second.
//
// fn may use the node, so a request that arrives while Open is still at it waits for that.
// After a second it is refused, as is one that arrives once the node closes, and fn never
// sees it: what somebody asked for a while ago is not to happen now.
//
// An error says that there is no answer, and so does nil for both. A transport that can
// tells the caller, who gets the text of the error, and on one that cannot the caller
// waits until it gives up. So a refusal the caller should hear about belongs in the
// response. A response that cannot be encoded is such an error too, although fn has done
// its work by then. [Hooks.Failing] is told either way, unless the node closes.
//
// A request is never handled twice by one program. Where several handle the same
// procedure, it is up to the transport whether it goes to one of them or to all. If to
// one, that can be one that closes, which refuses it although another could have taken it.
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

	// recoveries counts how often the transport has said that requests arrive again.
	recoveries atomic.Int64

	// closing has Close say, once, that the transport has failed since it was called.
	closing sync.Once
}

// Handle implements [driver.Handler]. The node counts it until the answer is out,
// and only then closes the driver.
func (s *server[Req, Res]) Handle(ctx context.Context, req driver.Message, answer driver.Answer) {
	lost := s.lost.Load()
	ctx = context.WithoutCancel(ctx) // for what it carries, and not for when it ends
	res, err := any(nil), s.n.admit()
	taken := err == nil
	if taken {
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
	mute, recoveries := s.mute.Load(), s.recoveries.Load()
	if err := answer(ctx, res, err); err != nil {
		err = fmt.Errorf("answer: %w", s.n.because(err))
		said := s.fails(&s.mute, err)
		switch {
		case said == nil && taken: // the node closes, so the hooks are not told
			s.n.lose(s.wrap(err))
		case s.recoveries.Load() != recoveries: // it was lost with a connection, and there is another by now
			s.works(&s.mute, said)
		}
		return
	}
	// A request has come and its answer has left, so what was wrong before that is over. It
	// says nothing about what has gone wrong since, nor does a refusal about responses.
	if err == nil {
		s.works(&s.mute, mute)
	}
	s.works(&s.lost, lost)
}

// Fail implements [driver.Handler]. A node that closes tells the hooks nothing. But if it still waits for a
// handler, what others have sent just before may be lost with the connection, unless this is only said once more.
func (s *server[Req, Res]) Fail(err error) {
	known := s.lost.Load()
	if s.fails(&s.lost, err) == nil && (known == nil || !errors.Is(err, *known)) {
		s.closing.Do(func() { s.n.lose(s.wrap(err)) })
	}
}

// Recover implements [driver.Handler].
func (s *server[Req, Res]) Recover() {
	s.recoveries.Add(1) // first, so that an answer that fails meanwhile either is seen here or sees this
	s.works(&s.mute, s.mute.Load())
	s.works(&s.lost, s.lost.Load())
}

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
