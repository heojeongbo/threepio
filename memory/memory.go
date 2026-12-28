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
// returns, and a call to a procedure nobody serves fails at once.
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
// wrong ends in silence. Here it is refused, so that a test finds it.
type Network struct {
	codec driver.Codec

	// mu is held while a message is delivered. That is what makes every
	// subscriber see the same order, the last one of which is what a retained
	// topic keeps, and what makes stopping a subscription wait for a delivery in
	// progress.
	mu         sync.Mutex
	cuts       int // interruptions that are not mended yet
	topics     map[string]driver.Endpoint
	procedures map[string]driver.Endpoint
	kept       map[string][]byte
	subs       map[*subscription]struct{}
	servers    map[string]*server
}

// NewNetwork returns a network whose messages travel as codec encodes them. They
// are encoded although they never leave the process, because a message shared
// with its sender would hide what the encoding of a real transport shows.
func NewNetwork(codec driver.Codec) *Network {
	return &Network{
		codec:      codec,
		topics:     map[string]driver.Endpoint{},
		procedures: map[string]driver.Endpoint{},
		kept:       map[string][]byte{},
		subs:       map[*subscription]struct{}{},
		servers:    map[string]*server{},
	}
}

// Driver returns a driver that connects one more program to the network.
func (n *Network) Driver() driver.Driver { return &conn{net: n} }

var (
	// errLost is what whoever receives or serves is told while the network is
	// interrupted, and errCut whoever sends, calls or answers.
	errLost = errors.New("there is no connection")
	errCut  = fmt.Errorf("%w: %w", driver.ErrNotSent, errLost)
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
// both are. Calling mend again does nothing.
func (n *Network) Interrupt() (mend func()) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cuts++
	for s := range n.subs {
		s.sink.Fail(errLost)
	}
	for _, s := range n.servers {
		if s.conn.open {
			s.h.Fail(errLost)
		}
	}
	return sync.OnceFunc(n.mend)
}

func (n *Network) mend() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cuts--; n.cuts > 0 {
		return
	}
	for s := range n.subs {
		n.connect(s)
	}
	for _, s := range n.servers {
		if s.conn.open {
			s.h.Recover()
		}
	}
}

type subscription struct {
	ep   driver.Endpoint
	sink driver.Sink
}

// connect has s receive from now on, beginning with what a retained topic has kept.
// mu is held.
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

	open  bool           // guarded by net.mu
	calls sync.WaitGroup // handlers in progress; grows only under net.mu, while open
}

var (
	_ driver.Publisher  = (*conn)(nil)
	_ driver.Subscriber = (*conn)(nil)
	_ driver.Caller     = (*conn)(nil)
	_ driver.Server     = (*conn)(nil)
)

// Open implements [driver.Driver].
func (c *conn) Open(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.net.mu.Lock()
	defer c.net.mu.Unlock()
	c.open = true
	for _, s := range c.net.servers {
		if s.conn == c && c.net.cuts > 0 {
			s.h.Fail(errLost)
		}
	}
	return nil
}

// Close implements [driver.Driver].
func (c *conn) Close() error {
	c.net.mu.Lock()
	c.open = false
	maps.DeleteFunc(c.net.servers, func(_ string, s *server) bool { return s.conn == c })
	c.net.mu.Unlock()

	c.calls.Wait()
	return nil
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
			return fmt.Errorf("%w: encode the message: %w", driver.ErrNotSent, err)
		}
		n.mu.Lock()
		defer n.mu.Unlock()
		if err := inTime(ctx); err != nil {
			return err
		}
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
	}, nil
}

// inTime says whether ctx still wants what it is asked for just before it is handed
// over, which encoding it and waiting for mu can have delayed. What is not handed over
// by then never is.
func inTime(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("%w: %w", driver.ErrNotSent, err)
	}
	return nil
}

// deliver hands a message to s if it is on a topic s reads. mu is held.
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

		n.mu.Lock()
		defer n.mu.Unlock()
		if n.cuts > 0 {
			sink.Fail(errLost)
		} else {
			n.connect(s)
		}
		n.subs[s] = struct{}{}
		return func() error {
			n.mu.Lock()
			defer n.mu.Unlock()
			delete(n.subs, s)
			return nil
		}, nil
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
	return func(ctx context.Context, req, res any) error {
		data, err := n.codec.Marshal(req)
		if err != nil {
			return fmt.Errorf("%w: encode the request: %w", driver.ErrNotSent, err)
		}
		answer, err := n.request(ctx, ep.Name, data)
		if err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case a := <-answer:
			if a.err != nil {
				return a.err
			}
			return n.codec.Unmarshal(a.data, res)
		}
	}, nil
}

type answer struct {
	data []byte
	err  error
}

// request has whoever serves the procedure answer data.
func (n *Network) request(ctx context.Context, procedure string, data []byte) (<-chan answer, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := inTime(ctx); err != nil {
		return nil, err
	}
	if n.cuts > 0 {
		return nil, errCut
	}
	s := n.servers[procedure]
	if s == nil || !s.conn.open {
		return nil, fmt.Errorf("%w: nobody serves it", driver.ErrNotSent)
	}
	c := make(chan answer, 1) // the caller may have given up by then
	reply := func(a answer) error {
		n.mu.Lock()
		defer n.mu.Unlock()
		if n.cuts > 0 {
			return errCut
		}
		c <- a
		return nil
	}
	s.conn.calls.Go(func() {
		req := driver.Encoded{Topic: procedure, Data: data, Codec: n.codec}
		s.h.Handle(context.Background(), req, func(_ context.Context, res any, err error) error {
			if err != nil {
				return reply(refusal(err))
			}
			encoded, err := n.codec.Marshal(res)
			if err != nil {
				return errors.Join(fmt.Errorf("encode the response: %w", err), reply(refusal(err)))
			}
			return reply(answer{data: encoded})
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
