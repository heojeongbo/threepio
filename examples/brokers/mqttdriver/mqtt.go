// Package mqttdriver carries threepio over MQTT 5.
//
// Everything is sent at quality of service 0, and no session outlives its connection. So
// nothing is sent or handled twice, and nothing waits at a broker for somebody to come,
// which is what package driver asks for. What does have to outlive a connection, the
// driver tells the broker again on the next one: what the program reads and serves, and
// the last message of each retained topic.
package mqttdriver

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"unicode"
	"unicode/utf8"

	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/packets"
	"github.com/eclipse/paho.golang/paho"
	"github.com/heojeongbo/threepio/driver"
)

type mqtt struct {
	cfg   autopaho.ClientConfig
	codec driver.Codec

	// These are set by Open.
	conn   *autopaho.ConnectionManager
	cancel context.CancelFunc // ends run, which ends conn
	tried  func()             // says that the first attempt to connect came to something

	// working are the goroutines of the driver: one that tells the broker who has come or gone, one
	// that gives it what is kept, and one for whoever is being told something, for each request and
	// for each write.
	working sync.WaitGroup

	// These grow only before Open.
	subs   []*subscription
	topics map[string]*topic // by what the broker calls them
	inbox  *inbox            // nil if the program calls nothing

	// writing is taken by whoever writes something, which whoever waits for it can give up. It guards
	// kept, the last message of each retained topic.
	writing chan struct{}
	kept    map[string]*retained

	// mu guards the rest, and what there is to tell whom. It is held neither while somebody is told
	// that, who may be busy for long, nor while something is written.
	mu       sync.Mutex
	link     *link                   // nil while there is no connection
	down     error                   // why there is none
	blamed   bool                    // the broker has ended the last one for something that it was sent
	takes    *paho.ConnackProperties // what the broker takes, once it has said so
	changed  []*subscription         // who has come or gone, and the broker has yet to hear of
	changing chan struct{}           // has room for one, which says that somebody has
	asked    map[int]*subscription   // what the broker was asked for on this one, by subscription.id
	lastID   int
	owes     bool // it may hold back the last message of a topic that it was asked for
}

// retained is the last message of a retained topic.
type retained struct {
	*paho.Publish
	on *link // that has brought it to the broker
}

var (
	_ driver.Publisher  = (*mqtt)(nil)
	_ driver.Subscriber = (*mqtt)(nil)
	_ driver.Caller     = (*mqtt)(nil)
	_ driver.Server     = (*mqtt)(nil)
)

// New returns a driver that connects as cfg says: where the broker is, what the program is
// called there, how it proves that, and how long to wait between two attempts. Messages travel
// as c encodes them.
//
// The session, the callbacks for messages and connections and the PingHandler are for the driver to
// set, and nobody calls a PublishHook. A connection is given up once nothing has moved on it for one
// and a half times KeepAlive, which is 5 seconds if cfg does not say, and up to 5 seconds later if it
// took long for something to leave just before.
//
// If the program makes its connections itself, with AttemptConnection, they are to keep little of
// what is written before the network takes it. The driver has the system keep 128 KB of it. And
// nobody may wait on one any more once it is closed, as [net.Conn] says.
func New(cfg autopaho.ClientConfig, c driver.Codec) driver.Driver {
	return &mqtt{
		cfg:      cfg,
		codec:    c,
		topics:   map[string]*topic{},
		writing:  make(chan struct{}, 1),
		kept:     map[string]*retained{},
		down:     autopaho.ConnectionDownError,
		changing: make(chan struct{}, 1),
		asked:    map[int]*subscription{},
	}
}

// subscription is something the broker is asked for, and who hears what it sends.
type subscription struct {
	listener
	options packets.SubOptions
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

// listener is somebody who hears what the broker sends. mu is held, so it does not take its time.
type listener interface {
	receive(m *paho.Publish)
	Fail(err error)
	Recover()
}

func (d *mqtt) subscribe(l listener, wanted bool, options packets.SubOptions) *subscription {
	s := &subscription{listener: l, options: options, wanted: wanted}
	d.subs = append(d.subs, s)
	return s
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

// shared is what the driver asks the broker for to serve a procedure, but for its name. With that
// each request is for one of the programs that serve it.
const shared = "$share/servers/" + requests

// longest is how many bytes a name can have, for MQTT to have a length for all that the driver
// makes of it.
const longest = math.MaxUint16 - len(shared)

// deepest is how many parts a name can have. A broker may end the connection if there are 200, and
// the driver adds a few.
const deepest = 190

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
	switch {
	case len(name) > longest:
		return "", fmt.Errorf("MQTT has no topic with a name of %d bytes: %w", len(name), errors.ErrUnsupported)
	case strings.HasPrefix(name, "$"), !utf8.ValidString(name), strings.ContainsFunc(name, unnamable):
		return "", fmt.Errorf("MQTT has no topic of the name %q: %w", name, errors.ErrUnsupported)
	}
	parts := strings.Split(name, "/")
	if len(parts) > deepest {
		return "", fmt.Errorf("a broker may take no name of %d parts: %w", len(parts), errors.ErrUnsupported)
	}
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

// unnamable reports whether r cannot be in a name. MQTT allows a broker to end the connection for
// most of these, and then each one after it would end like that.
func unnamable(r rune) bool {
	return r == '+' || r == '#' || unicode.IsControl(r) || unicode.Is(unicode.Noncharacter_Code_Point, r)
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
// A network that takes nothing any more keeps whoever writes waiting, whatever ctx says. So a
// goroutine does it, and whoever gives up once it has begun leaves it to that. Nothing else is
// written before it is done, and so nothing overtakes what was given up. And there is one of them,
// however many give up.
func (d *mqtt) publish(ctx context.Context, m *paho.Publish) error {
	packet, err := encode(m.Packet(), len(m.Topic)+len(m.Payload))
	if err != nil {
		return driver.NotSent(err) // since it is more than MQTT can say
	}
	select {
	case d.writing <- struct{}{}:
	case <-ctx.Done():
		return driver.NotSent(ctx.Err())
	}
	var decided atomic.Bool // whether it is written, by whoever comes first
	written := make(chan error, 1)
	d.working.Go(func() {
		defer func() { <-d.writing }()
		k, why := d.tell() // so that whoever has come by now hears what comes of m
		if k != nil || m.Retain {
			why = d.refusal(m, len(packet))
		}
		if why != nil {
			written <- driver.NotSent(why)
		} else if ctx.Err() == nil && decided.CompareAndSwap(false, true) {
			written <- d.write(k, m, packet)
		}
	})
	select {
	case err := <-written:
		return err
	case <-ctx.Done():
		if decided.CompareAndSwap(false, true) {
			return driver.NotSent(ctx.Err())
		}
		return ctx.Err()
	}
}

// write has k bring the broker the packet of m. Whoever calls it has the turn.
func (d *mqtt) write(k *link, m *paho.Publish, packet []byte) error {
	if m.Retain {
		d.kept[m.Topic] = &retained{m, k}
		if k != nil {
			_, _ = k.Write(packet)
		}
		return nil // if it is lost with the connection, the next one begins with it
	}
	n, err := k.Write(packet)
	if n < len(packet) {
		return driver.NotSent(k.lost()) // since a broker can make nothing of a part
	}
	return err
}

// encode returns the bytes of a packet, which are a few more than size.
func encode(p io.WriterTo, size int) ([]byte, error) {
	out := bytes.NewBuffer(make([]byte, 0, size+100))
	_, err := p.WriteTo(out)
	return out.Bytes(), err
}

// refusal returns why m is not to be sent, as far as the broker has said what it takes. If it were
// sent all the same, that would end the connection, and each one after it if m is kept.
func (d *mqtt) refusal(m *paho.Publish, size int) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	switch {
	case m.Properties != nil && m.Properties.ResponseTopic != "" && !d.inbox.open:
		return errors.New("no answer could arrive")
	case m.Retain && len(m.Payload) == 0:
		return errors.New("MQTT keeps no message of no bytes: that is how it is told to forget the last one")
	case m.Retain && d.takes != nil && !d.takes.RetainAvailable:
		return errors.New("the broker keeps no last message")
	}
	return d.tooLarge(size)
}

// tooLarge returns an error if the broker has said that it takes no packet of so many bytes. mu is
// held.
func (d *mqtt) tooLarge(size int) error {
	if d.takes == nil || d.takes.MaximumPacketSize == nil || int64(size) <= int64(*d.takes.MaximumPacketSize) {
		return nil
	}
	return fmt.Errorf("it makes %d bytes, and the broker takes %d", size, *d.takes.MaximumPacketSize)
}

// topic is a listener for all that the program reads by one name, or pattern. They share
// it, since a broker that is asked for the same twice forgets the first time.
type topic struct {
	*subscription
	d       *mqtt
	name    string
	readers map[*reader]struct{}
}

// backlog is how many bytes wait at most for a reader who takes longer to decode them than they
// take to come.
const backlog = 64 << 20

func (t *topic) receive(m *paho.Publish) {
	if reserved(m.Topic) || !driver.Match(t.name, m.Topic) {
		return // to MQTT, # is requests and answers as well, and a/# is also a
	}
	if t.last != nil && len(m.Payload) == 0 {
		delete(t.last, m.Topic)
		return // since that is how MQTT says that the last one is to be forgotten
	}
	msg := t.d.message(m)
	size := len(m.Topic) + cap(m.Payload) + 100 // about
	for r := range t.readers {
		if r.size > 0 && r.size+size > backlog {
			r.forget() // to go on with what is new
			t.catchUp(r)
		}
		r.put(news{tell: func() { r.do(func(s driver.Sink) { s.Deliver(msg) }) }, size: size})
	}
	if t.last != nil {
		t.last[m.Topic] = msg
	}
}

// leave has r hear nothing more.
func (t *topic) leave(r *reader) {
	t.d.mu.Lock()
	defer t.d.mu.Unlock()
	delete(t.readers, r)
	r.forget()
	t.wanted = len(t.readers) > 0
	t.d.change(t.subscription)
}

// catchUp has r hear the last messages, if they are retained.
func (t *topic) catchUp(r *reader) {
	for _, msg := range t.last {
		r.put(news{tell: func() { r.do(func(s driver.Sink) { s.Deliver(msg) }) }})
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

// reader is a subscription of the program.
type reader struct {
	mailbox

	// telling is held while the sink is called, so that stopping waits for that.
	telling sync.Mutex
	sink    driver.Sink // nil once it has stopped, so that nothing holds on to it
}

func (r *reader) do(f func(s driver.Sink)) {
	r.telling.Lock()
	defer r.telling.Unlock()
	if r.sink != nil {
		f(r.sink)
	}
}

func (r *reader) Fail(err error) { r.instead(func() { r.do(func(s driver.Sink) { s.Fail(err) }) }) }
func (r *reader) Recover()       { r.put(news{tell: func() { r.do(driver.Sink.Recover) }, stays: true}) }

func (r *reader) stop() {
	r.telling.Lock()
	defer r.telling.Unlock()
	r.sink = nil
}

// mailbox has what there is to tell somebody who may take their time with it. So a goroutine tells
// them, and holds no lock that anybody else waits for. The mu of the driver guards it.
type mailbox struct {
	d       *mqtt
	waiting []news
	size    int  // of all of it
	busy    bool // there is a goroutine
}

type news struct {
	tell  func()
	size  int  // in bytes, unless they are kept anyway
	stays bool // it is no message, and there is always room for it
}

func (b *mailbox) put(n news) {
	b.waiting = append(b.waiting, n)
	b.size += n.size
	if b.busy {
		return
	}
	b.busy = true
	b.d.working.Go(func() {
		for tell := b.next(); tell != nil; tell = b.next() {
			tell()
		}
	})
}

// instead has somebody told next that something is wrong, whatever else there was to tell. If they
// take longer than that lasts, they would hear more and more of what is over.
func (b *mailbox) instead(tell func()) {
	b.waiting, b.size = nil, 0
	b.put(news{tell: tell, stays: true})
}

// next takes out what comes next. It is called without mu.
func (b *mailbox) next() (tell func()) {
	b.d.mu.Lock()
	defer b.d.mu.Unlock()
	if len(b.waiting) == 0 {
		b.busy = false
		return nil
	}
	n := b.waiting[0]
	b.waiting[0] = news{} // or it would be kept for as long as others wait
	b.waiting = b.waiting[1:]
	b.size -= n.size
	return n.tell
}

// forget drops the messages that wait.
func (b *mailbox) forget() {
	b.waiting, b.size = slices.DeleteFunc(b.waiting, func(n news) bool { return !n.stays }), 0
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
		t.subscription = d.subscribe(t, false, packets.SubOptions{Topic: filter})
		if ep.Retained {
			t.last = map[string]driver.Message{}
		} else {
			t.options.RetainHandling = 2 // nothing old, even if somebody has it retained
		}
		d.topics[filter] = t
	}
	if ep.Retained != (t.last != nil) {
		return nil, fmt.Errorf("the program reads %q as retained and as not retained: %w", ep.Name, errors.ErrUnsupported)
	}
	return func(s driver.Sink) (stop func() error, err error) {
		r := &reader{mailbox: mailbox{d: d}, sink: s}
		d.mu.Lock()
		defer d.mu.Unlock()
		switch {
		case t.confirmed:
			r.Recover()
		case d.down != nil:
			r.Fail(d.down)
		} // otherwise the broker has yet to answer
		t.catchUp(r)
		t.readers[r] = struct{}{}
		t.wanted = true
		d.change(t.subscription)
		return func() error {
			t.leave(r)
			r.stop()
			return nil
		}, nil
	}, nil
}

// inbox is a listener for the answers to what the program calls.
type inbox struct {
	name  string   // of this run, so that no answer to an earlier one arrives
	open  bool     // or an answer would not arrive
	calls sync.Map // a chan *paho.Publish for each, by its correlation data
}

func (i *inbox) receive(m *paho.Publish) {
	if answer, ok := i.calls.LoadAndDelete(string(m.Properties.CorrelationData)); ok {
		answer.(chan *paho.Publish) <- m // which has room for it
	}
}

func (i *inbox) Fail(error) { i.open = false }
func (i *inbox) Recover()   { i.open = true }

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
		d.subscribe(d.inbox, true, packets.SubOptions{Topic: d.inbox.name})
	}
	return func(ctx context.Context, req any) (driver.Message, error) {
		data, err := d.codec.Marshal(req)
		if err != nil {
			return nil, driver.NotSent(fmt.Errorf("encode the request: %w", err))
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
	mailbox
	handler driver.Handler
}

func (s *service) receive(m *paho.Publish) {
	if m.Properties.ResponseTopic == "" {
		return // which is how MQTT tells a request from any other message
	}
	s.d.working.Go(func() { s.handler.Handle(context.Background(), s.d.message(m), s.d.answer(m)) })
}

func (s *service) Fail(err error) { s.instead(func() { s.handler.Fail(err) }) }
func (s *service) Recover()       { s.put(news{tell: s.handler.Recover, stays: true}) }

// DeclareServer implements [driver.Server].
func (d *mqtt) DeclareServer(ep driver.Endpoint, h driver.Handler) error {
	name, err := asFilter(ep.Name)
	if err != nil {
		return err
	}
	d.subscribe(&service{mailbox{d: d}, h}, true, packets.SubOptions{Topic: shared + name})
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
