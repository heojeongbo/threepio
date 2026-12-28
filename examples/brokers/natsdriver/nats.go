// Package natsdriver carries threepio over NATS, without JetStream.
//
// A topic is a subject, and a procedure is one that is served in a queue group. Nobody
// keeps the last message of a subject without JetStream, so a retained topic is refused.
package natsdriver

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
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
	services []service
	calling  bool // the program calls something

	connecting sync.WaitGroup // an Open that was given up may still be at it
	nc         *nats.Conn     // nil until it has connected, or knows that it has to go on trying
	gone       chan struct{}  // closed once nats.go has nothing more to tell
	working    sync.WaitGroup // a goroutine for each request and each write

	writing chan struct{} // taken to send, which whoever waits for it can give up
	inbox   string        // what the subjects begin with that answers come on
	calls   sync.Map      // a chan *nats.Msg for each call, by the subject of its answer

	// mu guards the rest. It is held while those who listen are told of the connection, and
	// not while a message is delivered.
	mu      sync.Mutex
	closed  bool
	readers map[*reader]struct{}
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
		url:     url,
		codec:   c,
		opts:    opts,
		gone:    make(chan struct{}),
		writing: make(chan struct{}, 1),
		readers: map[*reader]struct{}{},
	}
}

// Open implements [driver.Driver]. It waits for the first attempt to connect, but not for
// one that succeeds.
func (c *conn) Open(ctx context.Context) error {
	connected := make(chan error, 1)
	c.connecting.Go(func() { connected <- c.connect() }) // which takes no ctx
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

// apart tells whoever listens that there is no connection, and why.
func (c *conn) apart(_ *nats.Conn, err error) {
	err = errors.Join(nats.ErrDisconnected, err)
	c.tell(func(l listener) { l.Fail(err) })
}

// together tells them that there is one, once the server knows what they listen to: it
// answers a flush when it has read what was sent before that.
func (c *conn) together(nc *nats.Conn) {
	for nc.IsConnected() { // or it is lost again, and the next one is told of
		if nc.FlushTimeout(time.Second) == nil {
			c.tell(listener.Recover)
			return
		}
	}
}

type listener interface {
	Fail(err error)
	Recover()
}

// tell calls f for everybody who listens.
func (c *conn) tell(f func(l listener)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, s := range c.services {
		f(s)
	}
	for r := range c.readers {
		f(r)
	}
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
	return subject(ep.Name)
}

func (c *conn) message(m *nats.Msg) driver.Message {
	return driver.Encoded{Topic: strings.ReplaceAll(m.Subject, ".", "/"), Data: m.Data, Codec: c.codec}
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
		sub, err := c.nc.Subscribe(subject, func(m *nats.Msg) { r.Deliver(c.message(m)) })
		if err != nil {
			return nil, err
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		c.readers[r] = struct{}{}
		if !c.nc.IsConnected() {
			r.Fail(nats.ErrDisconnected)
		}
		return func() error {
			c.mu.Lock()
			delete(c.readers, r)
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
		if err := c.publish(ctx, &nats.Msg{Subject: subject, Reply: reply, Data: data}); err != nil {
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
	c.services = append(c.services, service{h, subject})
	return nil
}

// handle has a request handled on a goroutine of its own, which Close waits for.
func (c *conn) handle(s service, m *nats.Msg) {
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
