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
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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
	inbox    *inbox // nil if the program calls nothing

	connecting sync.WaitGroup // an Open that was given up may still be at it
	nc         *nats.Conn     // nil until it has connected, or knows that it has to go on trying
	gone       chan struct{}  // closed once nats.go has nothing more to tell
	working    sync.WaitGroup // a goroutine for each request and each write, and one that asks

	writing chan struct{} // taken to send, which whoever waits for it can give up

	// mu guards the rest. It is held while those who listen are told of the connection, and
	// not while a message is delivered.
	mu        sync.Mutex
	closed    bool
	listeners map[listener]string // and the subject that each has subscribed to
	link      *link               // nil while there is no connection
	why       error               // there is none, as far as nats.go has said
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
// connection, and whom it tells of that, is for the driver to set. The [nats.ErrorHandler] is
// the program's, and hears of everything that the driver does.
func New(url string, c driver.Codec, opts ...nats.Option) driver.Driver {
	return &conn{
		url:       url,
		codec:     c,
		opts:      opts,
		gone:      make(chan struct{}),
		writing:   make(chan struct{}, 1),
		listeners: map[listener]string{},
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
	tell := c.nc.ErrorHandler() // that of the program, or one of nats.go that prints it
	c.nc.SetErrorHandler(func(nc *nats.Conn, sub *nats.Subscription, err error) {
		if isRefusal(err) {
			c.refused(err)
		}
		tell(nc, sub, err)
	})
	var errs []error
	for _, s := range c.services {
		_, err := c.subscribe(s, s.subject, "servers", func(m *nats.Msg) { c.handle(s, m) })
		errs = append(errs, err)
	}
	if c.inbox != nil {
		c.inbox.subject = c.nc.NewInbox() + "."
		_, err := c.subscribe(c.inbox, c.inbox.subject+"*", "", c.inbox.receive)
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
	nc *nats.Conn

	// pending are those who have yet to hear whether the server has taken their subscription,
	// and whether it is being asked for them, which asking says of any.
	pending map[listener]bool
	asking  bool

	// heard is what the server refused last, as far as nats.go has passed that on, and until is
	// what it has yet to pass on before what the server has answered counts.
	heard, until error

	// unsure says that the server has refused somebody, and not whom.
	unsure bool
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
	c.link, c.why = &link{nc: nc, pending: make(map[listener]bool, len(c.listeners))}, nil
	for l := range c.listeners {
		c.link.pending[l] = false
	}
	c.ask()
}

// subscribe has f called with what arrives on subject, by one member of the queue if there is
// one, and l told whether anything does. mu is held before the server can hear of it, so that
// nobody is refused who is not known yet.
func (c *conn) subscribe(l listener, subject, queue string, f nats.MsgHandler) (*nats.Subscription, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	sub, err := c.nc.QueueSubscribe(subject, queue, f)
	if err != nil {
		return nil, err
	}
	c.listeners[l] = subject
	switch {
	case !c.nc.IsConnected():
		l.Fail(cmp.Or(c.why, nats.ErrDisconnected))
	case c.link != nil:
		c.link.pending[l] = false
		c.ask()
	} // otherwise nats.go is about to call together
	return sub, nil
}

// leave has l told nothing more, and nothing hold on to it.
func (c *conn) leave(l listener) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.listeners, l)
	if c.link != nil {
		delete(c.link.pending, l)
	}
}

// ask tells those who wait that the server knows of them, once it does. It reads one thing
// after another, so when it answers a flush it knows of whoever subscribed before that, and
// of nobody who has since. They wait for the next one, which is for all of them: however many
// come and go, the server is asked one thing at a time. mu is held.
//
// Whom it refuses it says before it answers. But nats.go passes that on from one goroutine and
// the answer from another, so this one may have to wait for the other.
func (c *conn) ask() {
	k := c.link
	if k.asking || k.unsure || len(k.pending) == 0 {
		return
	}
	k.asking = true
	for l := range k.pending {
		k.pending[l] = true
	}
	c.working.Go(func() {
		err := k.nc.FlushTimeout(math.MaxInt64) // or until the connection is lost
		c.mu.Lock()
		defer c.mu.Unlock()
		if err != nil || c.link != k {
			return // it is lost, and once there is another one they are all told of that
		}
		if last := k.nc.LastError(); isRefusal(last) && last != k.heard {
			k.until = last
			return
		}
		c.confirm()
	})
}

// confirm tells those whom the server was asked for that it knows of them, and asks for the
// others. mu is held.
func (c *conn) confirm() {
	k := c.link
	for l, asked := range k.pending {
		if asked {
			delete(k.pending, l)
			l.Recover()
		}
	}
	k.asking, k.until = false, nil
	c.ask()
}

// refused tells those whom the server refuses, as err says. They stay subscribed, for nats.go
// to try again on the next connection.
func (c *conn) refused(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	k := c.link
	if k == nil {
		return
	}
	if errors.Is(err, nats.ErrMaxSubscriptionsExceeded) {
		// It does not say whom. So it is any of those who have not been told that it works, and
		// nobody is any more on this connection.
		k.unsure = true
		for l := range k.pending {
			l.Fail(err)
		}
		clear(k.pending)
	}
	subject := unreadable(err)
	for l, s := range c.listeners {
		if s == subject {
			delete(k.pending, l)
			l.Fail(err)
		}
	}
	k.heard = err
	if k.until == err {
		c.confirm()
	}
}

// isRefusal reports whether err says that the server refuses something, and leaves the
// connection.
func isRefusal(err error) bool {
	return errors.Is(err, nats.ErrPermissionViolation) || errors.Is(err, nats.ErrMaxSubscriptionsExceeded)
}

// unreadable returns the subject that the program may not read, if that is what err says.
// nats.go has it nowhere but in the text.
func unreadable(err error) (subject string) {
	_, said, _ := strings.Cut(err.Error(), "Subscription to ")
	_, _ = fmt.Sscanf(said, "%q", &subject)
	return subject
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
		sub, err := c.subscribe(r, subject, "", func(m *nats.Msg) {
			if !reserved(m.Subject) { // which a pattern can match as well
				r.Deliver(c.message(m))
			}
		})
		if err != nil {
			return nil, err
		}
		return func() error {
			c.leave(r)
			err := sub.Unsubscribe()
			r.stop() // which nats.go does not wait for
			return err
		}, nil
	}, nil
}

// inbox is a listener for the answers to what the program calls.
type inbox struct {
	subject string                // what theirs begin with, of this run, so that none to an earlier one arrives
	calls   sync.Map              // a chan *nats.Msg for each call, by the subject of its answer
	refused atomic.Pointer[error] // why no answer can arrive
}

// receive hands an answer to whoever waits for it.
func (i *inbox) receive(m *nats.Msg) {
	if answer, ok := i.calls.LoadAndDelete(m.Subject); ok {
		answer.(chan *nats.Msg) <- m // which has room for it
	}
}

// Fail has nobody call any more if the server lets no answer in. No other err says that: without
// a connection no request leaves either, and one too many can be somebody else.
func (i *inbox) Fail(err error) {
	if errors.Is(err, nats.ErrPermissionViolation) {
		i.refused.Store(&err)
	}
}

func (i *inbox) Recover() { i.refused.Store(nil) }

// An answer that is an error says so in a header, and has the text for its data.
const outcome, refused = "Outcome", "refused"

// DeclareCaller implements [driver.Caller].
func (c *conn) DeclareCaller(ep driver.Endpoint) (driver.Call, error) {
	subject, err := subject(ep.Name)
	if err != nil {
		return nil, err
	}
	if c.inbox == nil {
		c.inbox = &inbox{}
	}
	return func(ctx context.Context, req any) (driver.Message, error) {
		data, err := c.codec.Marshal(req)
		if err != nil {
			return nil, driver.NotSent(fmt.Errorf("encode the request: %w", err))
		}
		if why := c.inbox.refused.Load(); why != nil {
			return nil, driver.NotSent(fmt.Errorf("no answer could arrive: %w", *why))
		}
		reply, answer := c.inbox.subject+rand.Text(), make(chan *nats.Msg, 1)
		c.inbox.calls.Store(reply, answer)
		defer c.inbox.calls.Delete(reply)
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
