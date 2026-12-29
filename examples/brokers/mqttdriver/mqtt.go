// Package mqttdriver carries threepio over MQTT 5.
//
// Everything is sent at quality of service 0, and no session outlives its connection. So
// nothing is sent or handled twice, and nothing waits at a broker for somebody to come,
// which is what package driver asks for. What does have to outlive a connection, the
// driver tells the broker again on the next one: what the program reads and serves, and
// the last message of each retained topic.
package mqttdriver

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/paho"
	"github.com/heojeongbo/threepio/driver"
)

type mqtt struct {
	cfg   autopaho.ClientConfig
	codec driver.Codec

	conn    *autopaho.ConnectionManager
	broker  atomic.Pointer[paho.ConnackProperties] // what it takes, once it has said so
	cancel  context.CancelFunc                     // ends conn and run
	working sync.WaitGroup                         // run, and a goroutine for each request and each write
	changed chan struct{}                          // has room for one: there is something to tell the broker
	tried   func()                                 // says that the first attempt to connect came to something

	// These grow only before Open.
	subs   []*subscription
	topics map[string]*topic // by what the broker calls them
	inbox  *inbox            // nil if the program calls nothing

	// mu is held while a message is delivered, so that stopping a subscription waits for one
	// in progress. Send and Call do without it, since a sink may come to use them.
	mu     sync.Mutex
	down   error                 // why there is no connection, once an attempt has failed
	asked  map[int]*subscription // what the broker was asked for on this one, by subscription.id
	lastID int

	// writing is taken to send, which whoever waits for it can give up. It guards kept, the
	// last message of each retained topic.
	writing chan struct{}
	kept    map[string]*paho.Publish
	fresh   atomic.Bool // the broker was not given them on this connection
}

var (
	_ driver.Publisher  = (*mqtt)(nil)
	_ driver.Subscriber = (*mqtt)(nil)
	_ driver.Caller     = (*mqtt)(nil)
	_ driver.Server     = (*mqtt)(nil)
)

// New returns a driver that connects as cfg says: where the broker is, what the program is
// called there, how it proves that, and how long to wait between two attempts. The session
// and the callbacks are for the driver to set. Messages travel as c encodes them.
func New(cfg autopaho.ClientConfig, c driver.Codec) driver.Driver {
	return &mqtt{
		cfg:     cfg,
		codec:   c,
		changed: make(chan struct{}, 1),
		topics:  map[string]*topic{},
		asked:   map[int]*subscription{},
		writing: make(chan struct{}, 1),
		kept:    map[string]*paho.Publish{},
	}
}

// Open implements [driver.Driver]. It waits for the first attempt to connect, so that a
// program can send and call right away, but not for one that succeeds.
func (d *mqtt) Open(ctx context.Context) (err error) {
	cfg := d.cfg
	cfg.ConnectTimeout = cmp.Or(cfg.ConnectTimeout, 2*time.Second)
	cfg.KeepAlive = cmp.Or(cfg.KeepAlive, 5) // or nobody notices a network that has gone quiet
	cfg.CleanStartOnInitialConnection = true
	cfg.SessionExpiryInterval = 0
	cfg.OnConnectionUp = func(_ *autopaho.ConnectionManager, ack *paho.Connack) { d.connected(ack) }
	cfg.OnConnectionDown = func() bool { d.apart(autopaho.ConnectionDownError); return true }
	cfg.OnConnectError = d.apart
	cfg.OnPublishReceived = []func(paho.PublishReceived) (bool, error){d.received}

	tried := make(chan struct{})
	d.tried = sync.OnceFunc(func() { close(tried) })
	running, cancel := context.WithCancel(context.Background())
	if d.conn, err = autopaho.NewConnection(running, cfg); err != nil {
		cancel()
		return err
	}
	d.cancel = cancel
	d.working.Go(func() { d.run(running) })
	select {
	case <-tried:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close implements [driver.Driver].
func (d *mqtt) Close() error {
	if d.conn == nil {
		return nil // it was never opened
	}
	d.cancel()
	<-d.conn.Done()
	d.mu.Lock()
	d.forgotten() // so that what may still arrive, as the client library says, is for nobody
	d.mu.Unlock()
	d.working.Wait()
	clear(d.kept) // the program may hold on to what it has declared, and that to the driver
	return nil
}

// connected has run tell the broker everything.
func (d *mqtt) connected(ack *paho.Connack) {
	d.broker.Store(ack.Properties)
	d.mu.Lock()
	defer d.mu.Unlock()
	d.down = nil
	d.fresh.Store(true)
	d.wake()
}

// apart tells whoever listens that there is no connection, and why.
func (d *mqtt) apart(err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.down = err
	d.forgotten()
	for _, s := range d.subs {
		s.Fail(err)
	}
	d.tried()
}

// forgotten is for when the broker has forgotten all that it was asked for.
func (d *mqtt) forgotten() {
	for _, s := range d.subs {
		d.forget(s)
	}
}

// forget is for when the broker sends nothing more for s. What came last may no longer be
// the last when somebody wants it again, and the broker sends that then.
func (d *mqtt) forget(s *subscription) {
	delete(d.asked, s.id)
	s.confirmed = false
	clear(s.last)
}

func (d *mqtt) wake() {
	select {
	case d.changed <- struct{}{}:
	default: // it is about to look anyway
	}
}

// run tells the broker whatever there is to tell, until ctx ends.
func (d *mqtt) run(ctx context.Context) {
	var again <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-d.changed:
		case <-again:
		}
		again = nil
		// The next connection starts anew, so a lost one is nothing to ask again on.
		if err := d.tell(ctx); err != nil && !errors.Is(err, autopaho.ConnectionDownError) {
			again = time.After(100 * time.Millisecond)
		}
		d.tried()
	}
}

// tell returns an error if telling it again may help.
func (d *mqtt) tell(ctx context.Context) error {
	if d.fresh.Swap(false) {
		d.restore(ctx)
	}
	add, drop := d.changes()
	if len(drop) > 0 {
		// If this fails, the broker may go on sending what nobody hears.
		_, _ = d.conn.Unsubscribe(ctx, &paho.Unsubscribe{Topics: drop})
	}
	errs := make([]error, len(add))
	var asking sync.WaitGroup
	for i, s := range add {
		asking.Go(func() { errs[i] = d.ask(ctx, s) })
	}
	asking.Wait()
	return errors.Join(errs...)
}

// subscription is something the broker is asked for, and who hears what it sends.
type subscription struct {
	listener
	options paho.SubscribeOptions
	wanted  bool

	// id is what the broker puts on all it sends for this. A message on a topic that two of
	// them match arrives once for each, and that says for which. It changes each time the
	// broker is asked, because what still arrives for the last time is old.
	id int

	// confirmed says that the broker sends for it, as it has said itself.
	confirmed bool

	// last has the last message of each topic, by its name, if they are retained. It is for
	// a reader who joins others: the broker sends it only when it is asked.
	last map[string]driver.Message
}

// listener is somebody who hears what the broker sends. It is told with mu held.
type listener interface {
	receive(m *paho.Publish)
	Fail(err error)
	Recover()
}

func (d *mqtt) subscribe(l listener, wanted bool, options paho.SubscribeOptions) *subscription {
	s := &subscription{listener: l, options: options, wanted: wanted}
	d.subs = append(d.subs, s)
	return s
}

// changes returns what the broker has yet to be asked for, and what it need not send any
// more.
func (d *mqtt) changes() (add []*subscription, drop []string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, s := range d.subs {
		switch asked := d.asked[s.id] == s; {
		case s.wanted && !asked:
			d.lastID++
			s.id = d.lastID
			d.asked[s.id] = s
			add = append(add, s)
		case !s.wanted && asked:
			d.forget(s)
			drop = append(drop, s.options.Topic)
		}
	}
	return add, drop
}

// ask asks the broker for s, and tells its listener what came of it. An error means that
// asking again may help.
func (d *mqtt) ask(ctx context.Context, s *subscription) error {
	ack, err := d.conn.Subscribe(ctx, &paho.Subscribe{
		Properties:    &paho.SubscribeProperties{SubscriptionIdentifier: &s.id},
		Subscriptions: []paho.SubscribeOptions{s.options},
	})
	if err != nil && ack != nil {
		err = fmt.Errorf("the broker refuses it: %s", cmp.Or(ack.Properties.ReasonString, ack.Packet().Reason(0)))
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	switch {
	case err != nil:
		d.forget(s)
		s.Fail(err)
	case d.asked[s.id] == s: // the connection has not been lost since
		s.confirmed = true
		s.Recover()
	}
	if ack != nil {
		return nil // whatever the broker says is final
	}
	return err
}

// received hands on what arrives. It is called by one goroutine at a time.
func (d *mqtt) received(p paho.PublishReceived) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if id := p.Packet.Properties.SubscriptionIdentifier; id != nil {
		if s := d.asked[*id]; s != nil {
			s.receive(p.Packet)
		}
	}
	return true, nil
}

func (d *mqtt) message(m *paho.Publish) driver.Message {
	return driver.Encoded{Topic: strings.TrimPrefix(m.Topic, requests), Data: m.Payload, Codec: d.codec}
}

// MQTT has one kind of name for everything. So the driver has requests and answers travel
// under names that begin with these, and no topic does. Otherwise a message on a topic would
// be a request to the procedure of the same name.
const requests, answers = "requests/", "answers/"

func reserved(name string) bool {
	return strings.HasPrefix(name, requests) || strings.HasPrefix(name, answers)
}

// asTopic is asFilter for a topic.
func asTopic(name string) (string, error) {
	if reserved(name) {
		return "", fmt.Errorf("the name %q is for requests and answers: %w", name, errors.ErrUnsupported)
	}
	return asFilter(name)
}

// asFilter returns what MQTT calls a name, or a pattern.
func asFilter(name string) (string, error) {
	if strings.HasPrefix(name, "$") || strings.ContainsAny(name, "+#\x00") || !utf8.ValidString(name) {
		return "", fmt.Errorf("MQTT has no topic of the name %q: %w", name, errors.ErrUnsupported)
	}
	parts := strings.Split(name, "/")
	for i, p := range parts {
		switch {
		case strings.HasSuffix(p, "...}"):
			parts[i] = "#"
		case strings.HasPrefix(p, "{"):
			parts[i] = "+"
		}
	}
	return strings.Join(parts, "/"), nil
}

// DeclarePublisher implements [driver.Publisher].
func (d *mqtt) DeclarePublisher(ep driver.Endpoint) (driver.Send, error) {
	name, err := asTopic(ep.Name)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, v any) error {
		data, err := d.codec.Marshal(v)
		if err != nil {
			return driver.NotSent(fmt.Errorf("encode the message: %w", err))
		}
		return d.publish(ctx, &paho.Publish{Topic: name, Payload: data, Retain: ep.Retained})
	}, nil
}

// publish hands m to the network, unless it has been given up by now.
//
// A network that takes nothing any more keeps the client library waiting, whatever ctx says.
// So a goroutine does it, which whoever has given up leaves to that. Nothing else is written
// before it is done, and so nothing overtakes what was given up.
func (d *mqtt) publish(ctx context.Context, m *paho.Publish) error {
	select {
	case d.writing <- struct{}{}:
	case <-ctx.Done():
		return driver.NotSent(ctx.Err())
	}
	if err := cmp.Or(ctx.Err(), d.refusal(m)); err != nil { // even if it was its turn as well
		<-d.writing
		return driver.NotSent(err)
	}
	if m.Retain {
		d.kept[m.Topic] = m
	}
	written := make(chan error, 1)
	d.working.Go(func() {
		defer func() { <-d.writing }()
		_, err := d.conn.Publish(ctx, m)
		written <- err
	})
	select {
	case err := <-written:
		switch {
		case m.Retain:
			return nil // if it is lost with the connection, the next one begins with it
		case errors.Is(err, autopaho.ConnectionDownError):
			return driver.NotSent(err)
		}
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// refusal says why the broker would not take m, as far as it has said so. If m is sent all
// the same, that ends the connection, and each one after it if m is kept.
func (d *mqtt) refusal(m *paho.Publish) error {
	if m.Retain && len(m.Payload) == 0 {
		return errors.New("MQTT keeps no message of no bytes: that is how it is told to forget the last one")
	}
	takes := d.broker.Load()
	if takes == nil {
		return nil // there was no connection yet
	}
	if m.Retain && !takes.RetainAvailable {
		return errors.New("the broker keeps no last message")
	}
	if limit := takes.MaximumPacketSize; limit != nil {
		if size, _ := m.Packet().WriteTo(io.Discard); size > int64(*limit) {
			return fmt.Errorf("it makes %d bytes, and the broker takes %d", size, *limit)
		}
	}
	return nil
}

// restore gives the broker what is kept. It may have been sent while there was no
// connection, and a broker that was started again knows nothing any more.
func (d *mqtt) restore(ctx context.Context) {
	d.writing <- struct{}{}
	defer func() { <-d.writing }()
	for _, m := range d.kept {
		if d.refusal(m) == nil { // or it was sent before the broker could say so
			_, _ = d.conn.Publish(ctx, m) // if this fails, the next connection begins with it
		}
	}
}

// topic is a listener for all that the program reads by one name, or pattern. They share
// it, since a broker that is asked for the same twice forgets the first time.
type topic struct {
	*subscription
	d       *mqtt
	name    string
	readers map[*reader]struct{}
}

type reader struct{ driver.Sink }

func (t *topic) receive(m *paho.Publish) {
	if reserved(m.Topic) || !driver.Match(t.name, m.Topic) {
		return // to MQTT, # is requests and answers as well, and a/# is also a
	}
	msg := t.d.message(m)
	if t.last != nil {
		t.last[m.Topic] = msg
	}
	for r := range t.readers {
		r.Deliver(msg)
	}
}

func (t *topic) Fail(err error) {
	for r := range t.readers {
		r.Fail(err)
	}
}

func (t *topic) Recover() {
	for r := range t.readers {
		r.Recover()
	}
}

// DeclareSubscriber implements [driver.Subscriber]. It has no use for r: a broker sends
// whatever there is.
func (d *mqtt) DeclareSubscriber(ep driver.Endpoint, _ driver.Reading) (driver.Receive, error) {
	filter, err := asTopic(ep.Name)
	if err != nil {
		return nil, err
	}
	t := d.topics[filter]
	if t == nil {
		t = &topic{d: d, name: ep.Name, readers: map[*reader]struct{}{}}
		t.subscription = d.subscribe(t, false, paho.SubscribeOptions{Topic: filter})
		if ep.Retained {
			t.last = map[string]driver.Message{}
		} else {
			t.options.RetainHandling = 2 // nothing old, even if somebody has it retained
		}
		d.topics[filter] = t
	}
	if ep.Retained != (t.last != nil) {
		return nil, errors.New("the program reads the same as retained and as not retained")
	}
	return func(s driver.Sink) (stop func() error, err error) {
		r := &reader{s}
		d.mu.Lock()
		defer d.mu.Unlock()
		switch {
		case t.confirmed:
			r.Recover()
		case d.down != nil:
			r.Fail(d.down)
		} // otherwise the broker has yet to answer
		for _, msg := range t.last {
			r.Deliver(msg)
		}
		t.readers[r] = struct{}{}
		t.wanted = true
		d.wake()
		return func() error {
			d.mu.Lock()
			defer d.mu.Unlock()
			delete(t.readers, r)
			t.wanted = len(t.readers) > 0
			d.wake()
			return nil
		}, nil
	}, nil
}

// inbox is a listener for the answers to what the program calls.
type inbox struct {
	name  string      // of this run, so that no answer to an earlier one arrives
	open  atomic.Bool // or an answer would not arrive
	calls sync.Map    // a chan *paho.Publish for each, by its correlation data
}

func (i *inbox) receive(m *paho.Publish) {
	if answer, ok := i.calls.LoadAndDelete(string(m.Properties.CorrelationData)); ok {
		answer.(chan *paho.Publish) <- m // which has room for it
	}
}

func (i *inbox) Fail(error) { i.open.Store(false) }
func (i *inbox) Recover()   { i.open.Store(true) }

// An answer that is an error says so in a user property, and has the text for its payload.
const outcome, refused = "outcome", "refused"

// DeclareCaller implements [driver.Caller].
func (d *mqtt) DeclareCaller(ep driver.Endpoint) (driver.Call, error) {
	name, err := asFilter(ep.Name)
	if err != nil {
		return nil, err
	}
	if d.inbox == nil {
		d.inbox = &inbox{name: answers + rand.Text()}
		d.subscribe(d.inbox, true, paho.SubscribeOptions{Topic: d.inbox.name})
	}
	return func(ctx context.Context, req any) (driver.Message, error) {
		data, err := d.codec.Marshal(req)
		if err != nil {
			return nil, driver.NotSent(fmt.Errorf("encode the request: %w", err))
		}
		if !d.inbox.open.Load() {
			return nil, driver.NotSent(errors.New("no answer could arrive"))
		}
		id, answer := rand.Text(), make(chan *paho.Publish, 1)
		d.inbox.calls.Store(id, answer)
		defer d.inbox.calls.Delete(id)
		if err := d.publish(ctx, &paho.Publish{Topic: requests + name, Payload: data, Properties: &paho.PublishProperties{
			ResponseTopic: d.inbox.name, CorrelationData: []byte(id),
		}}); err != nil {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case m := <-answer:
			if m.Properties.User.Get(outcome) == refused {
				return nil, fmt.Errorf("%w: %s", driver.ErrRefused, m.Payload)
			}
			return d.message(m), nil
		}
	}, nil
}

// service is a listener for the requests to a procedure.
type service struct {
	driver.Handler
	d *mqtt
}

func (s service) receive(m *paho.Publish) {
	if m.Properties.ResponseTopic == "" {
		return // which is how MQTT tells a request from any other message
	}
	s.d.working.Go(func() { s.Handle(context.Background(), s.d.message(m), s.d.answer(m)) })
}

// DeclareServer implements [driver.Server].
func (d *mqtt) DeclareServer(ep driver.Endpoint, h driver.Handler) error {
	name, err := asFilter(ep.Name)
	if err != nil {
		return err
	}
	// Shared, so that each request is for one of the programs that serve it.
	d.subscribe(service{h, d}, true, paho.SubscribeOptions{Topic: "$share/servers/" + requests + name})
	return nil
}

func (d *mqtt) answer(req *paho.Publish) driver.Answer {
	return func(ctx context.Context, res any, err error) error {
		m := &paho.Publish{
			Topic:      req.Properties.ResponseTopic,
			Properties: &paho.PublishProperties{CorrelationData: req.Properties.CorrelationData},
		}
		var encoding error
		if err == nil {
			if m.Payload, err = d.codec.Marshal(res); err != nil {
				encoding = fmt.Errorf("encode the response: %w", err)
			}
		}
		if err != nil {
			m.Payload = []byte(err.Error())
			m.Properties.User.Add(outcome, refused)
		}
		return errors.Join(encoding, d.publish(ctx, m))
	}
}
