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
	"net"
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

	inbox *inbox // nil if the program calls nothing
	lost  error  // what was sent and may not have arrived, once run has ended

	// These are set by Open, which has nats.go look at opts.
	options  nats.Options
	quiet    bool          // no handler of the program is to hear of a connection that it closes itself
	patience time.Duration // of each link, as taking is
	taking   time.Duration
	dial     func(ctx context.Context, network, address string) (net.Conn, error)
	cancel   context.CancelFunc // ends run

	// working are the goroutines of the driver: one that keeps it connected, one that asks the server
	// whom it knows of, and one for whoever is being told something, for each request and for each
	// write.
	working  sync.WaitGroup
	handling sync.WaitGroup // those of them that are for a request
	writing  chan struct{}  // taken to send, which whoever waits for it can give up

	// mu guards the rest, and what each listener is to be told. It is held neither while one is told
	// that nor while nats.go is asked for something.
	mu        sync.Mutex
	notices   []notice // what waits to be told to the handlers of the program
	reporting bool     // there is a goroutine that does that
	closing   bool
	listeners map[*listener]bool // those that there are
	link      *link              // nil while there is no connection
	why       error              // there is none
	changed   []*listener        // who has come or gone, and link has yet to hear of
	changing  chan struct{}      // has room for one, which says that somebody has
	known     chan struct{}      // is closed once link has heard of whoever has come or gone by now
}

var (
	_ driver.Publisher  = (*conn)(nil)
	_ driver.Subscriber = (*conn)(nil)
	_ driver.Caller     = (*conn)(nil)
	_ driver.Server     = (*conn)(nil)
)

// New returns a driver that connects to one of the servers in url, separated by commas. Messages
// travel as c encodes them. With opts the program says how it proves who it is, how long to
// wait between two attempts to connect, and the like. What becomes of a connection that is lost
// is for the driver to say, whatever they say of that, and so is when something is written. It
// needs the [nats.ClosedHandler] itself. The [nats.ErrorHandler] is the program's, and hears of
// whatever nats.go does. Each connection is a new one, so a [nats.ConnectHandler] hears of each,
// and a [nats.ReconnectHandler] of none.
//
// If the program makes its connections itself, with [nats.SetCustomDialer], they are to keep little
// of what is written before the network takes it. The driver has the system keep 128 KB of it. And
// nobody may wait on one any more once it is closed, as [net.Conn] says.
func New(url string, c driver.Codec, opts ...nats.Option) driver.Driver {
	return &conn{
		url:       url,
		codec:     c,
		opts:      slices.Clone(opts), // since the program may go on to use the same slice for another
		writing:   make(chan struct{}, 1),
		listeners: map[*listener]bool{},
		changing:  make(chan struct{}, 1),
	}
}

// Open implements [driver.Driver]. It waits for the first attempt to connect, but not for
// one that succeeds. If it does, the server knows by then what the program serves.
func (c *conn) Open(ctx context.Context) error {
	if err := c.prepare(); err != nil {
		return err
	}
	if i := c.inbox; i != nil {
		prefix := strings.TrimSuffix(cmp.Or(c.options.InboxPrefix, nats.InboxPrefix), ".")
		if strings.Contains("."+prefix+".", "..") || strings.ContainsAny(prefix, " \t\r\n") {
			return fmt.Errorf("no answer could arrive, as a server does not take the inbox prefix %q", prefix)
		}
		i.prefix = fmt.Sprintf("%s.%s.", prefix, rand.Text())
		i.listener = &listener{subject: i.prefix + "*", receive: i.receive, interested: &reader{}} // which tells nobody
		c.listeners[i.listener] = true
	}
	running, cancel := context.WithCancel(context.WithoutCancel(ctx))
	c.cancel = cancel
	tried := make(chan struct{})
	c.working.Go(func() { c.run(running, sync.OnceFunc(func() { close(tried) })) })
	select {
	case <-tried:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close implements [driver.Driver]. It waits until the server has read what was sent, but for no longer
// than underway, and returns an error if it may not have.
func (c *conn) Close() error {
	if c.cancel == nil {
		return nil // it has not been opened
	}
	c.mu.Lock()
	c.closing, c.notices = true, nil
	c.mu.Unlock()
	c.cancel()
	late := time.AfterFunc(underway, func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.link != nil {
			_ = c.link.end(errors.New("the server does not read what it was sent")) // whatever is waiting for it
		}
	})
	defer late.Stop()
	c.working.Wait()
	return c.lost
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

// longest is how many bytes a name can have. A server takes lines of 4096, unless it is told
// otherwise, and the one with a request has the subject for the answer in it as well. It ends the
// connection if there are more.
const longest = 3500

// subject returns what NATS calls a name, or a pattern.
func subject(name string) (string, error) {
	if len(name) > longest {
		return "", fmt.Errorf("NATS has no subject for a name of %d bytes: %w", len(name), errors.ErrUnsupported)
	}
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
	if reserved(s) {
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

// publish has nats.go write m, unless it has been given up by now.
//
// A network that takes nothing any more keeps nats.go waiting, whatever ctx says. So a
// goroutine does it, and whoever gives up once it has begun leaves it to that. Nothing else is
// sent before it is done, and so nothing overtakes what was given up.
func (c *conn) publish(ctx context.Context, m *nats.Msg) error {
	select {
	case c.writing <- struct{}{}:
	case <-ctx.Done():
		return driver.NotSent(ctx.Err())
	}
	k, err := c.connected(ctx)
	if err == nil && m.Reply != "" {
		err = c.unheard()
	}
	if err != nil {
		<-c.writing
		return driver.NotSent(err)
	}
	var decided atomic.Bool // whether it is written, by whoever comes first
	written := make(chan error, 1)
	c.working.Go(func() {
		defer func() { <-c.writing }()
		if err := driver.Leaving(ctx); err != nil {
			written <- driver.NotSent(err)
		} else if decided.CompareAndSwap(false, true) {
			err := k.nc.PublishMsg(m)
			if err == nil && m.Reply == "" { // or it is a request, and whoever has sent it waits for the answer
				k.sent.Store(true)
			}
			written <- err
		}
	})
	select {
	case err := <-written:
		for _, instead := range []error{nats.ErrConnectionClosed, nats.ErrMaxPayload, nats.ErrHeadersNotSupported} {
			if errors.Is(err, instead) { // of writing anything
				return driver.NotSent(err)
			}
		}
		return err
	case <-ctx.Done():
		if decided.CompareAndSwap(false, true) {
			return driver.NotSent(ctx.Err())
		}
		return ctx.Err()
	}
}

// connected returns the connection for a message to leave on, or why it cannot. The server has been
// told by then of whoever has come before that. So the program hears what comes of the message, and
// the answer if it is a request.
func (c *conn) connected(ctx context.Context) (*link, error) {
	c.mu.Lock()
	k, known, why := c.link, c.known, c.why
	c.mu.Unlock()
	if k == nil {
		return nil, why
	}
	select {
	case <-known:
	case <-k.over:
	case <-ctx.Done():
	}
	return k, k.idle(ctx) // which tells which one it was
}

// unheard returns why no answer could arrive, as far as anybody knows. If the server allows no more
// subscriptions, it may well be another one that it has refused.
func (c *conn) unheard() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if why := c.inbox.deaf; why != nil && !errors.Is(why, nats.ErrMaxSubscriptionsExceeded) {
		return fmt.Errorf("no answer could arrive: %w", why)
	}
	return nil
}

// reader is a subscription of the program.
type reader struct {
	// mu is held while the sink is called, so that this is done by one goroutine at a time,
	// and stopping waits for it.
	mu   sync.Mutex
	sink driver.Sink // nil once it has stopped, so that nothing holds on to it
}

func (r *reader) do(f func(s driver.Sink)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sink != nil {
		f(r.sink)
	}
}

func (r *reader) Fail(err error) { r.do(func(s driver.Sink) { s.Fail(err) }) }
func (r *reader) Recover()       { r.do(driver.Sink.Recover) }

func (r *reader) stop() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sink = nil
}

// DeclareSubscriber implements [driver.Subscriber]. It has no use for the Reading: a server
// sends whatever there is.
func (c *conn) DeclareSubscriber(ep driver.Endpoint, _ driver.Reading) (driver.Receive, error) {
	subject, err := topic(ep)
	if err != nil {
		return nil, err
	}
	return func(s driver.Sink) (stop func() error, err error) {
		r := &reader{sink: s}
		l := &listener{subject: subject, interested: r}
		l.receive = func(k *link, m *nats.Msg) {
			if reserved(m.Subject) || strings.Contains(m.Subject, "/") {
				return // which a pattern can match as well, or which would pass for the name of another topic
			}
			r.do(func(s driver.Sink) {
				if c.hears(k, l) { // or it would seem to work once it has been said to fail
					s.Deliver(c.message(m))
				}
			})
		}
		c.come(l)
		return func() error {
			c.leave(l)
			r.stop()
			return nil
		}, nil
	}, nil
}

// inbox is where the answers go to what the program calls.
type inbox struct {
	*listener
	prefix string   // of the subjects of this run, so that no answer to an earlier one arrives
	calls  sync.Map // a chan *nats.Msg for each call, by the subject of its answer
}

// receive hands an answer to whoever waits for it.
func (i *inbox) receive(_ *link, m *nats.Msg) {
	if answer, ok := i.calls.LoadAndDelete(m.Subject); ok {
		answer.(chan *nats.Msg) <- m // which has room for it
	}
}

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
		reply, answer := c.inbox.prefix+rand.Text(), make(chan *nats.Msg, 1)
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
				return nil, driver.NotSent(driver.ErrUnserved)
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
	l := &listener{subject: requests + subject, queue: "servers", interested: h}
	l.receive = func(k *link, m *nats.Msg) { c.handle(k, l, h, m) }
	c.listeners[l] = true
	return nil
}

// handle has a request to l handled on a goroutine of its own, which Close waits for.
func (c *conn) handle(k *link, l *listener, h driver.Handler, m *nats.Msg) {
	if m.Reply == "" {
		return // whoever has sent it does not ask for an answer
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.link != k { // nats.go may still have one once k is over, and after Close
		return
	}
	c.handling.Add(1)
	c.working.Go(func() {
		defer c.handling.Done()
		h.Handle(context.Background(), c.message(m), c.answer(m))
		c.again(k, l)
	})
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
