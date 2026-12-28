// Package natsdriver carries threepio over NATS, without JetStream.
//
// A topic is a subject, and a procedure is one that begins with "requests." and is served in
// a queue group. Nobody keeps the last message of a subject without JetStream, so a retained
// topic is refused.
package natsdriver

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/heojeongbo/threepio/driver"
	"github.com/nats-io/nats.go"
)

type conn struct {
	url   string
	codec driver.Codec
	opts  []nats.Option

	// These grow only before Open.
	services []*service
	calling  bool // the program calls something

	connecting sync.WaitGroup // an Open that was given up may still be at it
	nc         *nats.Conn     // nil until it has connected, or knows that it has to go on trying
	gone       chan struct{}  // closed once nats.go has nothing more to tell
	working    sync.WaitGroup // a goroutine for each request and each write, and one that asks

	writing chan struct{} // taken to send, which whoever waits for it can give up
	inbox   string        // what the subjects begin with that answers come on
	calls   sync.Map      // a chan *nats.Msg for each call, by the subject of its answer

	// mu guards the rest. It is held while those who listen are told of the connection, and
	// not while a message is delivered.
	mu        sync.Mutex
	closed    bool
	listeners map[listener]struct{}
	link      *link // nil while there is no connection
	why       error // there is none, as far as nats.go has said
}

// listener is somebody who has subscribed, and is told whether that is of any use.
type listener interface {
	Fail(err error)
	Recover()
}

type service struct {
	driver.Handler
	subject string
}

var (
	_ driver.Publisher  = (*conn)(nil)
	_ driver.Subscriber = (*conn)(nil)
	_ driver.Caller     = (*conn)(nil)
	_ driver.Server     = (*conn)(nil)
)

// New returns a driver that connects to the servers in url, separated by commas. Messages
// travel as c encodes them. With opts the program says how it proves who it is, how long to
// wait between two attempts to connect, and the like. What nats.go does without a
// connection, and whom it tells of that, is for the driver to set.
func New(url string, c driver.Codec, opts ...nats.Option) driver.Driver {
	return &conn{
		url:       url,
		codec:     c,
		opts:      opts,
		gone:      make(chan struct{}),
		writing:   make(chan struct{}, 1),
		listeners: map[listener]struct{}{},
	}
}

// Open implements [driver.Driver]. It waits for the first attempt to connect, but not for
// one that succeeds.
//
// nats.go takes no ctx for that. When Open is given up it returns, but then Close waits for
// the attempt to end. That can take as long as the [nats.Timeout] of the program, or 2
// seconds if it sets none, and longer if there are several servers to try.
func (c *conn) Open(ctx context.Context) error {
	connected := make(chan error, 1)
	c.connecting.Go(func() { connected <- c.connect() })
	select {
	case err := <-connected:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *conn) connect() (err error) {
	// It notices a network that has gone quiet, unless the program says how soon.
	quiet := []nats.Option{nats.PingInterval(2 * time.Second), nats.FlusherTimeout(5 * time.Second)}
	c.nc, err = nats.Connect(c.url, slices.Concat(quiet, c.opts, []nats.Option{c.steady})...)
	if err != nil {
		return err
	}
	var errs []error
	for _, s := range c.services {
		_, err := c.nc.QueueSubscribe(s.subject, "servers", func(m *nats.Msg) { c.handle(s, m) })
		errs = append(errs, err)
		c.join(s)
	}
	if c.calling {
		c.inbox = c.nc.NewInbox() + "." // of this run, so that no answer to an earlier one arrives
		_, err := c.nc.Subscribe(c.inbox+"*", c.answered)
		errs = append(errs, err)
	}
	if c.nc.IsConnected() {
		_ = c.nc.FlushTimeout(time.Second) // so that the server knows of these when Open returns
	}
	return errors.Join(errs...)
}

// steady is a [nats.Option] with what the driver relies on.
func (c *conn) steady(o *nats.Options) error {
	// It goes on trying to connect, whether it was connected before or not.
	o.RetryOnFailedConnect = true
	o.AllowReconnect = true
	o.MaxReconnect = -1
	o.IgnoreAuthErrorAbort = true
	// It keeps nothing meanwhile that would be old by the time it is connected again.
	o.ReconnectBufSize = -1
	// It calls these one after another, and the last one always.
	o.ConnectedCB = c.together
	o.ReconnectedCB = c.together
	o.DisconnectedErrCB = c.apart
	o.ReconnectErrCB = c.apart
	o.ClosedCB = func(*nats.Conn) { close(c.gone) }
	o.NoCallbacksAfterClientClose = false
	return nil
}

// Close implements [driver.Driver].
func (c *conn) Close() error {
	c.connecting.Wait()
	if c.nc == nil {
		return nil
	}
	c.nc.Close() // which first sends what it has taken, if it can
	<-c.gone
	c.mu.Lock()
	c.closed = true // which nats.go does not wait for: a request may still arrive
	c.mu.Unlock()
	c.working.Wait()
	return nil
}

// link is a connection, from when nats.go says that there is one until it says that there is
// none.
type link struct {
	nc      *nats.Conn
	waiting []listener // who has yet to hear that the server knows of them
	asking  bool       // it is being asked for those who came before
}

// apart tells whoever listens that there is no connection, and why.
func (c *conn) apart(_ *nats.Conn, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.link, c.why = nil, errors.Join(nats.ErrDisconnected, err)
	for l := range c.listeners {
		l.Fail(c.why)
	}
}

// together has them all told that there is one.
func (c *conn) together(nc *nats.Conn) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.link, c.why = &link{nc: nc, waiting: slices.Collect(maps.Keys(c.listeners))}, nil
	c.ask()
}

// join adds l to them, once it has subscribed.
func (c *conn) join(l listener) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.listeners[l] = struct{}{}
	switch {
	case !c.nc.IsConnected():
		l.Fail(cmp.Or(c.why, nats.ErrDisconnected))
	case c.link != nil:
		c.link.waiting = append(c.link.waiting, l)
		c.ask()
	} // otherwise nats.go is about to call together
}

// ask tells those who wait that the server knows of them, once it does. It reads one thing
// after another, so when it answers a flush it knows of whoever subscribed before that, and
// of nobody who has since. They wait for the next one, which is for all of them: however many
// come and go, the server is asked one thing at a time. mu is held.
func (c *conn) ask() {
	k := c.link
	if k.asking || len(k.waiting) == 0 {
		return
	}
	asked := k.waiting
	k.asking, k.waiting = true, nil
	c.working.Go(func() {
		err := k.nc.FlushTimeout(math.MaxInt64) // or until the connection is lost
		c.mu.Lock()
		defer c.mu.Unlock()
		if err != nil || c.link != k {
			return // it is lost, and once there is another one they are all told of that
		}
		for _, l := range asked {
			l.Recover()
		}
		k.asking = false
		c.ask()
	})
}

// NATS has one kind of name for everything. So the driver has requests travel on subjects
// that begin with this, and no topic does. Otherwise a message on a topic would be a request
// to the procedure of the same name.
const requests = "requests."

// reserved reports whether subject is one for something else than a topic: for a request, for
// an answer, which goes to what nats.go calls an inbox, or for what NATS does itself.
func reserved(subject string) bool {
	return strings.HasPrefix(subject, requests) || strings.HasPrefix(subject, "_INBOX") || strings.HasPrefix(subject, "$")
}

// subject returns what NATS calls a name, or a pattern.
func subject(name string) (string, error) {
	parts := strings.Split(name, "/")
	for i, p := range parts {
		switch {
		case strings.HasSuffix(p, "...}"):
			parts[i] = ">"
		case strings.HasPrefix(p, "{"):
			parts[i] = "*"
		case p == "" || strings.HasPrefix(name, "$") || strings.ContainsAny(p, ".*> \t\r\n"):
			return "", fmt.Errorf("NATS has no subject for the name %q: %w", name, errors.ErrUnsupported)
		}
	}
	return strings.Join(parts, "."), nil
}

// topic is subject for a topic.
func topic(ep driver.Endpoint) (string, error) {
	if ep.Retained {
		return "", fmt.Errorf("nobody keeps the last message of a subject without JetStream: %w", errors.ErrUnsupported)
	}
	s, err := subject(ep.Name)
	if err == nil && reserved(s) {
		err = fmt.Errorf("the name %q is for requests and answers: %w", ep.Name, errors.ErrUnsupported)
	}
	return s, err
}

func (c *conn) message(m *nats.Msg) driver.Message {
	name := strings.ReplaceAll(strings.TrimPrefix(m.Subject, requests), ".", "/")
	return driver.Encoded{Topic: name, Data: m.Data, Codec: c.codec}
}

// DeclarePublisher implements [driver.Publisher].
func (c *conn) DeclarePublisher(ep driver.Endpoint) (driver.Send, error) {
	subject, err := topic(ep)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, v any) error {
		data, err := c.codec.Marshal(v)
		if err != nil {
			return driver.NotSent(fmt.Errorf("encode the message: %w", err))
		}
		return c.publish(ctx, &nats.Msg{Subject: subject, Data: data})
	}, nil
}

// publish hands m to nats.go, unless it has been given up by now.
//
// A network that takes nothing any more keeps nats.go waiting, whatever ctx says. So a
// goroutine does it, which whoever has given up leaves to that. Nothing else is sent before
// it is done, and so nothing overtakes what was given up.
func (c *conn) publish(ctx context.Context, m *nats.Msg) error {
	select {
	case c.writing <- struct{}{}:
	case <-ctx.Done():
		return driver.NotSent(ctx.Err())
	}
	if err := ctx.Err(); err != nil { // even if it was its turn as well
		<-c.writing
		return driver.NotSent(err)
	}
	written := make(chan error, 1)
	c.working.Go(func() {
		defer func() { <-c.writing }()
		written <- c.nc.PublishMsg(m)
	})
	select {
	case err := <-written:
		if errors.Is(err, nats.ErrReconnectBufExceeded) || errors.Is(err, nats.ErrMaxPayload) {
			return driver.NotSent(err)
		}
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// reader is a subscription of the program.
type reader struct {
	driver.Sink

	// mu is held while the sink is called, so that this is done by one goroutine at a time,
	// and stopping waits for it.
	mu      sync.Mutex
	stopped bool
}

func (r *reader) do(f func(s driver.Sink)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.stopped {
		f(r.Sink)
	}
}

func (r *reader) Deliver(m driver.Message) { r.do(func(s driver.Sink) { s.Deliver(m) }) }
func (r *reader) Fail(err error)           { r.do(func(s driver.Sink) { s.Fail(err) }) }
func (r *reader) Recover()                 { r.do(driver.Sink.Recover) }

func (r *reader) stop() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stopped = true
}

// DeclareSubscriber implements [driver.Subscriber]. It has no use for the Reading: a server
// sends whatever there is.
func (c *conn) DeclareSubscriber(ep driver.Endpoint, _ driver.Reading) (driver.Receive, error) {
	subject, err := topic(ep)
	if err != nil {
		return nil, err
	}
	return func(s driver.Sink) (stop func() error, err error) {
		r := &reader{Sink: s}
		sub, err := c.nc.Subscribe(subject, func(m *nats.Msg) {
			if !reserved(m.Subject) { // which a pattern can match as well
				r.Deliver(c.message(m))
			}
		})
		if err != nil {
			return nil, err
		}
		c.join(r)
		return func() error {
			c.mu.Lock()
			delete(c.listeners, r)
			c.mu.Unlock()
			err := sub.Unsubscribe()
			r.stop() // which nats.go does not wait for
			return err
		}, nil
	}, nil
}

// An answer that is an error says so in a header, and has the text for its data.
const outcome, refused = "Outcome", "refused"

// DeclareCaller implements [driver.Caller].
func (c *conn) DeclareCaller(ep driver.Endpoint) (driver.Call, error) {
	subject, err := subject(ep.Name)
	if err != nil {
		return nil, err
	}
	c.calling = true
	return func(ctx context.Context, req any) (driver.Message, error) {
		data, err := c.codec.Marshal(req)
		if err != nil {
			return nil, driver.NotSent(fmt.Errorf("encode the request: %w", err))
		}
		reply, answer := c.inbox+rand.Text(), make(chan *nats.Msg, 1)
		c.calls.Store(reply, answer)
		defer c.calls.Delete(reply)
		if err := c.publish(ctx, &nats.Msg{Subject: requests + subject, Reply: reply, Data: data}); err != nil {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case m := <-answer:
			switch {
			case len(m.Data) == 0 && m.Header.Get("Status") == "503": // which is what the server says
				return nil, driver.NotSent(nats.ErrNoResponders)
			case m.Header.Get(outcome) == refused:
				return nil, fmt.Errorf("%w: %s", driver.ErrRefused, m.Data)
			}
			return c.message(m), nil
		}
	}, nil
}

// answered hands an answer to whoever waits for it.
func (c *conn) answered(m *nats.Msg) {
	if answer, ok := c.calls.LoadAndDelete(m.Subject); ok {
		answer.(chan *nats.Msg) <- m // which has room for it
	}
}

// DeclareServer implements [driver.Server].
func (c *conn) DeclareServer(ep driver.Endpoint, h driver.Handler) error {
	subject, err := subject(ep.Name)
	if err != nil {
		return err
	}
	c.services = append(c.services, &service{h, requests + subject})
	return nil
}

// handle has a request handled on a goroutine of its own, which Close waits for.
func (c *conn) handle(s *service, m *nats.Msg) {
	if m.Reply == "" {
		return // whoever has sent it does not ask for an answer
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed {
		c.working.Go(func() { s.Handle(context.Background(), c.message(m), c.answer(m)) })
	}
}

func (c *conn) answer(req *nats.Msg) driver.Answer {
	return func(ctx context.Context, res any, err error) error {
		m := &nats.Msg{Subject: req.Reply}
		var encoding error
		if err == nil {
			if m.Data, err = c.codec.Marshal(res); err != nil {
				encoding = fmt.Errorf("encode the response: %w", err)
			}
		}
		if err != nil {
			m.Data = []byte(err.Error())
			m.Header = nats.Header{outcome: {refused}}
		}
		return errors.Join(encoding, c.publish(ctx, m))
	}
}
