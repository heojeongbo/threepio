// Package memory is a transport within one process.
//
// It is for running a program without what it usually talks to. A test, or a
// fake of the other side, is one more node on the same [Network], and the
// program cannot tell:
//
//	net := memory.NewNetwork(driver.JSON)
//	program := threepio.New(net.Driver())
//	other := threepio.New(net.Driver())
//
// It does what a transport may do and nothing one may not. That includes using
// the bytes of a message again once it has been delivered, which finds whoever
// still looks at them, and losing the connection when a test asks for that, with
// [Network.Interrupt]. Two things are settled that a real transport leaves open, so
// that a test needs no sleeping: a message has reached every subscriber when Send
// returns, which waits for each to decode it, and a call to a procedure nobody serves
// fails at once.
//
// One mistake does not show here. A decoder that makes a call has it answered, while on
// a transport that receives everything on one goroutine it waits in vain. See
// [driver.Codec].
package memory

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"

	"github.com/heojeongbo/threepio/driver"
)

// Network connects the drivers it makes. A topic or procedure is found by its
// name.
//
// Both ends of a topic have to declare the same [driver.Endpoint], and a
// procedure can be served by one driver at a time. On many transports getting that
// wrong ends in silence. Here it is refused, so that a test finds it. That goes for what
// an Endpoint says, and not for a pattern, which stands for many.
//
// What a name stands for is settled by whoever declares it first, and for as long as there
// is the network: a contract does not end with one of the programs that keep to it. So tests
// that have nothing to do with each other have a network each.
type Network struct {
	codec driver.Codec

	// turn is taken to deliver a message, and to tell programs of the connection. One at
	// a time is what makes every subscriber see the same order, the last one of which is
	// what a retained topic keeps, and what makes stopping a subscription wait for a
	// delivery in progress. Whoever waits for it can give up. It guards kept and subs.
	turn chan struct{}
	kept map[string][]byte
	subs map[*subscription]struct{}

	// mu guards the rest. It is never held while a program's own code runs, such as its
	// decoder, so a call waits for none of that. It is taken after turn, not before it.
	mu         sync.Mutex
	topics     map[string]driver.Endpoint
	procedures map[string]driver.Endpoint
	servers    map[string]*server

	// These change in a turn and under mu, so either is enough to read them.
	cuts int            // interruptions that are not mended yet
	open map[*conn]bool // the programs that are
}

// NewNetwork returns a network whose messages travel as codec encodes them. They
// are encoded although they never leave the process, because a message shared
// with its sender would hide what the encoding of a real transport shows.
func NewNetwork(codec driver.Codec) *Network {
	return &Network{
		codec:      codec,
		turn:       make(chan struct{}, 1),
		kept:       map[string][]byte{},
		subs:       map[*subscription]struct{}{},
		topics:     map[string]driver.Endpoint{},
		procedures: map[string]driver.Endpoint{},
		servers:    map[string]*server{},
		open:       map[*conn]bool{},
	}
}

// Driver returns a driver that connects one more program to the network.
func (n *Network) Driver() driver.Driver { return &conn{net: n} }

// inTurn has f run when its turn comes, unless ctx has ended by then.
func (n *Network) inTurn(ctx context.Context, f func()) error {
	select {
	case n.turn <- struct{}{}:
		defer func() { <-n.turn }()
	case <-ctx.Done():
	}
	if err := ctx.Err(); err != nil { // even if it was its turn as well
		return err
	}
	f()
	return nil
}

var (
	// errLost is what whoever receives or serves is told while the network is
	// interrupted, and errCut whoever sends, calls or answers.
	errLost = errors.New("there is no connection")
	errCut  = driver.NotSent(errLost)

	errNobody = driver.NotSent(driver.ErrUnserved)
)

// Interrupt has every program on the network lose its connection, as restarting a
// broker between them does, until mend is called. Meanwhile
//
//   - nothing arrives, and what is sent or called fails with [driver.ErrNotSent],
//     except that the last message of a retained topic is taken for later;
//   - a request that is being handled goes on being handled, but an answer does not
//     get out, and whoever waits for it does so until it gives up;
//   - programs open and close, and start and stop receiving, as they do otherwise.
//
// Whoever receives or serves is told that the connection is lost, and by mend that
// it is back. A retained topic then delivers its last message once more, as it does
// to a subscription that is made again. All of that is done when Interrupt and mend
// return.
//
// If one interruption begins before another is mended, the connection is back when
// both are. Calling mend again does nothing. Both wait for a message that is being
// delivered, so neither is for a hook or a decoder to call.
func (n *Network) Interrupt() (mend func()) {
	_ = n.inTurn(context.Background(), func() {
		n.mu.Lock()
		n.cuts++
		n.mu.Unlock()
		for s := range n.subs {
			s.sink.Fail(errLost)
		}
		for c := range n.open {
			c.lost()
		}
	})
	return sync.OnceFunc(n.mend)
}

// Delete has the last message of a retained topic be gone, as others can on a broker. Whoever
// subscribes from now on does not hear it, and whoever receives the topic as a retained one is
// told with [driver.Deleted]. While the network is interrupted nobody is, and as with many a
// broker nobody hears of it afterwards.
//
// Like Interrupt it waits for a message that is being delivered.
func (n *Network) Delete(topic string) {
	_ = n.inTurn(context.Background(), func() {
		delete(n.kept, topic)
		if n.cuts > 0 {
			return
		}
		for s := range n.subs {
			if s.ep.Retained && driver.Match(s.ep.Name, topic) {
				s.sink.Deliver(driver.Deleted{Topic: topic})
			}
		}
	})
}

func (n *Network) mend() {
	_ = n.inTurn(context.Background(), func() {
		n.mu.Lock()
		n.cuts--
		n.mu.Unlock()
		if n.cuts > 0 {
			return
		}
		for s := range n.subs {
			n.connect(s)
		}
		for c := range n.open {
			for _, h := range c.handlers {
				h.Recover()
			}
		}
	})
}

type subscription struct {
	ep   driver.Endpoint
	sink driver.Sink
}

// connect has s receive from now on, beginning with what a retained topic has kept. It
// is its turn.
func (n *Network) connect(s *subscription) {
	s.sink.Recover()
	if s.ep.Retained {
		for _, topic := range slices.Sorted(maps.Keys(n.kept)) {
			n.deliver(s, topic, n.kept[topic])
		}
	}
}

type server struct {
	conn *conn
	h    driver.Handler
}

// conn is one program on the network.
type conn struct {
	net *Network

	handlers []driver.Handler // of what it serves, which is declared before it opens
	calls    sync.WaitGroup   // requests being handled; grows only under net.mu, while it is open
}

var (
	_ driver.Publisher  = (*conn)(nil)
	_ driver.Subscriber = (*conn)(nil)
	_ driver.Caller     = (*conn)(nil)
	_ driver.Server     = (*conn)(nil)
)

// Open implements [driver.Driver].
func (c *conn) Open(ctx context.Context) error {
	n := c.net
	return n.inTurn(ctx, func() {
		n.mu.Lock()
		n.open[c] = true
		n.mu.Unlock()
		if n.cuts > 0 {
			c.lost()
		}
	})
}

// Close implements [driver.Driver].
func (c *conn) Close() error {
	n := c.net
	n.mu.Lock()
	maps.DeleteFunc(n.servers, func(_ string, s *server) bool { return s.conn == c })
	opened := n.open[c]
	n.mu.Unlock()

	if opened { // or nobody tells it anything
		_ = n.inTurn(context.Background(), func() {
			n.mu.Lock()
			defer n.mu.Unlock()
			delete(n.open, c)
		})
	}
	c.calls.Wait()
	return nil
}

// lost tells whoever serves that there is no connection.
func (c *conn) lost() {
	for _, h := range c.handlers {
		h.Fail(errLost)
	}
}

// agree records ep as what its name stands for, or refuses it if the name
// already stands for something else.
func agree(known map[string]driver.Endpoint, ep driver.Endpoint) error {
	if driver.IsPattern(ep.Name) {
		return nil // it stands for many
	}
	have, ok := known[ep.Name]
	if ok && have != ep {
		return fmt.Errorf("another program declares it as %+v, not %+v", have, ep)
	}
	known[ep.Name] = ep
	return nil
}

// DeclarePublisher implements [driver.Publisher].
func (c *conn) DeclarePublisher(ep driver.Endpoint) (driver.Send, error) {
	n := c.net
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := agree(n.topics, ep); err != nil {
		return nil, err
	}
	return func(ctx context.Context, v any) error {
		data, err := n.codec.Marshal(v)
		if err != nil {
			return driver.NotSent(fmt.Errorf("encode the message: %w", err))
		}
		if late := n.inTurn(ctx, func() { err = n.send(ep, data) }); late != nil {
			return driver.NotSent(late)
		}
		return err
	}, nil
}

// send delivers data to whoever reads ep. It is its turn.
func (n *Network) send(ep driver.Endpoint, data []byte) error {
	if ep.Retained {
		n.kept[ep.Name] = data
	} else if n.cuts > 0 {
		return errCut
	}
	if n.cuts == 0 { // or mend delivers it
		for s := range n.subs {
			n.deliver(s, ep.Name, data)
		}
	}
	return nil
}

// deliver hands a message to s if it is on a topic s reads. It is its turn.
func (n *Network) deliver(s *subscription, topic string, data []byte) {
	if driver.Match(s.ep.Name, topic) {
		data = bytes.Clone(data)
		s.sink.Deliver(driver.Encoded{Topic: topic, Data: data, Codec: n.codec})
		clear(data)
	}
}

// DeclareSubscriber implements [driver.Subscriber]. It has no use for r: there
// is nothing to save by leaving messages out.
func (c *conn) DeclareSubscriber(ep driver.Endpoint, _ driver.Reading) (driver.Receive, error) {
	n := c.net
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := agree(n.topics, ep); err != nil {
		return nil, err
	}
	return func(sink driver.Sink) (func() error, error) {
		s := &subscription{ep: ep, sink: sink}
		start := func() {
			if n.cuts > 0 {
				sink.Fail(errLost)
			} else {
				n.connect(s)
			}
			n.subs[s] = struct{}{}
		}
		stop := func() error {
			return n.inTurn(context.Background(), func() { delete(n.subs, s) })
		}
		return stop, n.inTurn(context.Background(), start)
	}, nil
}

// DeclareServer implements [driver.Server].
func (c *conn) DeclareServer(ep driver.Endpoint, h driver.Handler) error {
	n := c.net
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := agree(n.procedures, ep); err != nil {
		return err
	}
	if n.servers[ep.Name] != nil {
		return errors.New("another program already serves it")
	}
	n.servers[ep.Name] = &server{conn: c, h: h}
	c.handlers = append(c.handlers, h)
	return nil
}

// DeclareCaller implements [driver.Caller].
func (c *conn) DeclareCaller(ep driver.Endpoint) (driver.Call, error) {
	n := c.net
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := agree(n.procedures, ep); err != nil {
		return nil, err
	}
	return func(ctx context.Context, req any) (driver.Message, error) {
		data, err := n.codec.Marshal(req)
		if err != nil {
			return nil, driver.NotSent(fmt.Errorf("encode the request: %w", err))
		}
		answer, err := n.request(ctx, ep.Name, data)
		if err != nil {
			return nil, err
		}
		select {
		case a := <-answer:
			return n.answered(ep, a)
		case <-ctx.Done():
		}
		select {
		case a := <-answer: // which came first, or at the same time
			return n.answered(ep, a)
		default:
			return nil, ctx.Err()
		}
	}, nil
}

func (n *Network) answered(ep driver.Endpoint, a answer) (driver.Message, error) {
	if a.err != nil {
		return nil, a.err
	}
	return driver.Encoded{Topic: ep.Name, Data: a.data, Codec: n.codec}, nil
}

type answer struct {
	data []byte
	err  error
}

// passes says why a request, or the answer to one, is not handed over, if it is not. What
// has been given up by now, while it was encoded perhaps, never is. mu is held.
func (n *Network) passes(ctx context.Context) error {
	if err := driver.Leaving(ctx); err != nil {
		return driver.NotSent(err)
	}
	if n.cuts > 0 {
		return errCut
	}
	return nil
}

// request has whoever serves the procedure answer data.
func (n *Network) request(ctx context.Context, procedure string, data []byte) (<-chan answer, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.passes(ctx); err != nil {
		return nil, err
	}
	s := n.servers[procedure]
	if s == nil || !n.open[s.conn] {
		return nil, errNobody
	}
	c := make(chan answer, 1) // the caller may have given up by then
	reply := func(ctx context.Context, a answer) error {
		n.mu.Lock()
		defer n.mu.Unlock()
		if err := n.passes(ctx); err != nil {
			return err
		}
		c <- a
		return nil
	}
	s.conn.calls.Go(func() {
		req := driver.Encoded{Topic: procedure, Data: data, Codec: n.codec}
		s.h.Handle(context.Background(), req, func(ctx context.Context, res any, err error) error {
			if err != nil {
				return reply(ctx, refusal(err))
			}
			encoded, err := n.codec.Marshal(res)
			if err != nil {
				return errors.Join(fmt.Errorf("encode the response: %w", err), reply(ctx, refusal(err)))
			}
			return reply(ctx, answer{data: encoded})
		})
		clear(data)
	})
	return c, nil
}

// refusal has the caller hear err as text, which is all that would have crossed a
// network.
func refusal(err error) answer {
	return answer{err: fmt.Errorf("%w: %s", driver.ErrRefused, err)}
}
