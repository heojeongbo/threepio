package threepio

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/heojeongbo/threepio/driver"
)

// feed is the one subscription a declared topic has on the transport, and
// everybody in the program who reads it.
type feed[T any] struct {
	*endpoint
	receive driver.Receive

	// always says the topic is received from Open to Close, rather than while
	// somebody is subscribed.
	always bool

	// gate is held while the subscription on the transport is started and
	// stopped. Stopping waits for a message being delivered, so nothing a
	// delivery needs is under gate.
	gate sync.Mutex
	stop func() error // nil while nothing is received

	// garbled is nil unless the name is a pattern and the hooks are listened to. A
	// delivery uses it, and what is done while there can be none.
	garbled garbled

	// newest is what a State reads, whose topic has one name. It is written under mu and read
	// without it, so that reading the state of something waits for nobody.
	newest atomic.Pointer[Message[T]]

	// mu guards what a delivery touches, and is held only as long as that takes.
	mu    sync.Mutex
	at    time.Time              // when the last message arrived, whatever has become of it
	kept  map[string]*Message[T] // the newest under each name, if the topic is retained
	next  chan struct{}          // closed by the next message, if anybody waits for it
	subs  map[*Subscription[T]]struct{}
	pacer *pacer[T] // between the messages and subs
}

func newFeed[T any](n *Node, t Topic[T], always bool, opts []Option) *feed[T] {
	f := &feed[T]{
		endpoint: newEndpoint(n, "subscribe", Endpoint(t), opts),
		always:   always,
		kept:     map[string]*Message[T]{},
		subs:     map[*Subscription[T]]struct{}{},
	}
	f.pacer = newPacer(f.reading.Every, &f.mu, f.hand)
	return f
}

// declare declares the topic, for the node to open and close the feed.
func (f *feed[T]) declare(check func() error) {
	f.endpoint.declare(check, func() (err error) {
		if f.receive, err = driver.DeclareSubscriber(f.n.d, f.ep, f.reading); err != nil {
			return err
		}
		f.n.feeds = append(f.n.feeds, f)
		return nil
	})
}

// open starts receiving, if the feed always does.
func (f *feed[T]) open() {
	if !f.always {
		return
	}
	f.gate.Lock()
	defer f.gate.Unlock()
	if err := f.start(); err != nil {
		f.refuse(err)
	}
}

// close stops receiving and ends every subscription.
func (f *feed[T]) close() error {
	f.gate.Lock()
	defer f.gate.Unlock()
	err := f.halt()
	f.garbled = nil

	f.mu.Lock()
	defer f.mu.Unlock()
	for s := range f.subs {
		f.end(s)
	}
	return err
}

// start starts receiving, unless that is under way. gate is held.
func (f *feed[T]) start() error {
	if f.stop != nil {
		return nil
	}
	if f.garbled == nil && driver.IsPattern(f.ep.Name) && f.n.Hooks.listen() {
		f.garbled = garbled{}
	}
	defer func() {
		if f.stop == nil { // it has failed, if only because a decoder panicked
			f.forget() // since something may have arrived before that
		}
	}()
	stop, err := f.receive(sink[T]{f})
	if err != nil {
		return err
	}
	f.stop = stop
	return nil
}

// halt stops receiving, if that is under way. gate is held.
func (f *feed[T]) halt() error {
	if f.stop == nil {
		return nil
	}
	err := f.stop()
	f.stop = nil
	f.forget()
	if err != nil {
		return f.wrap(err)
	}
	return nil
}

// forget drops what was received, once nothing is any more.
func (f *feed[T]) forget() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.newest.Store(nil)
	clear(f.kept)
	f.pacer.forget()
}

func (f *feed[T]) subscribe(buffer int) (*Subscription[T], error) {
	if err := f.Err(); err != nil {
		return nil, err
	}
	f.gate.Lock()
	defer f.gate.Unlock()
	// Under gate, which close takes once the node is no longer usable: from here
	// the subscription is one that close will find.
	if err := f.n.enter(); err != nil {
		return nil, f.wrap(err)
	}
	defer f.n.busy.Done()

	c := make(chan Message[T], max(buffer, 1))
	s := &Subscription[T]{C: c, c: c, f: f}

	f.mu.Lock()
	f.subs[s] = struct{}{}
	s.since = f.at
	inOrder := func(a, b *Message[T]) int { return a.At.Compare(b.At) }
	for _, m := range slices.SortedFunc(maps.Values(f.kept), inOrder) {
		s.push(m)
	}
	f.mu.Unlock()

	defer func() {
		if f.stop == nil { // nobody will ever have s, to close it
			f.mu.Lock()
			defer f.mu.Unlock()
			f.end(s)
		}
	}()
	if err := f.start(); err != nil {
		return nil, f.wrap(err)
	}
	return s, nil
}

func (f *feed[T]) unsubscribe(s *Subscription[T]) error {
	f.gate.Lock()
	defer f.gate.Unlock()

	f.mu.Lock()
	_, live := f.subs[s]
	if live {
		f.end(s)
	}
	idle := len(f.subs) == 0
	if idle {
		f.pacer.forget() // whoever subscribes next has not read anything just now
	}
	f.mu.Unlock()

	if live && idle && !f.always {
		return f.halt()
	}
	return nil
}

// end takes s off the feed. mu is held.
func (f *feed[T]) end(s *Subscription[T]) {
	delete(f.subs, s)
	close(s.c)
}

// after returns the newest message if it arrived after t, and otherwise a
// channel that is closed when the next one arrives.
func (f *feed[T]) after(t time.Time) (*Message[T], <-chan struct{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if m := f.newest.Load(); m != nil && m.At.After(t) {
		return m, nil
	}
	if f.next == nil {
		f.next = make(chan struct{})
	}
	return nil, f.next
}

// sink is a feed as the driver sees it.
type sink[T any] struct{ f *feed[T] }

// Deliver implements [driver.Sink]. It decodes here because m does not outlive
// it, and hands the value over without waiting for anybody who reads it.
func (s sink[T]) Deliver(m driver.Message) {
	f := s.f
	msg := &Message[T]{Value: new(T), Name: m.Name(), At: time.Now()} // before the hook, which takes its time
	f.works(&f.lost, f.lost.Load())
	err := m.Decode(msg.Value)
	if f.ep.Retained && errors.Is(err, driver.ErrDeleted) {
		f.deleted(msg.Name)
		return
	}
	f.decoded(msg.Name, err)
	if err != nil {
		return
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	// Two messages can arrive within one step of the clock, and State.Wait tells
	// messages apart by when they arrived.
	if !msg.At.After(f.at) {
		msg.At = f.at.Add(1)
	}
	f.at = msg.At
	f.newest.Store(msg)
	if f.ep.Retained {
		f.kept[msg.Name] = msg
	}
	if f.next != nil {
		close(f.next)
		f.next = nil
	}
	if len(f.subs) > 0 {
		f.pacer.take(msg)
	}
}

// deleted has nobody get the last message of topic any more, which is gone. Whoever has it already
// is not told, since there is no message that says so.
func (f *feed[T]) deleted(topic string) {
	f.decoded(topic, nil) // and if that one could not be decoded, nothing is wrong any more
	f.mu.Lock()
	defer f.mu.Unlock()
	f.newest.Store(nil)
	delete(f.kept, topic)
	f.pacer.drop(topic)
}

// decoded has the hooks hear what decoding a message on topic has come to, if that is
// news.
func (f *feed[T]) decoded(topic string, err error) {
	e := f.endpoint
	if f.garbled != nil {
		e = f.garbled.decoded(f.endpoint, topic, err)
	}
	switch {
	case err != nil:
		e.fails(&e.wrong, fmt.Errorf("decode the message: %w", err))
	case e != nil:
		e.works(&e.wrong, e.wrong.Load())
	}
}

// garbled has the topics that a pattern has found and whose last message could not be
// decoded, by name. For the hooks each is an endpoint of its own, since one says nothing
// about the others.
type garbled map[string]*endpoint

// decoded returns which of them fails or works again, now that decoding a message on
// topic has come to err. It is nil if there is nothing to say.
func (g garbled) decoded(pattern *endpoint, topic string, err error) *endpoint {
	e := g[topic]
	switch {
	case err == nil:
		delete(g, topic)
	case e == nil:
		ep := pattern.ep
		ep.Name = topic
		e = newEndpoint(pattern.n, pattern.op, ep, nil)
		g[topic] = e
	}
	return e
}

// Fail implements [driver.Sink].
func (s sink[T]) Fail(err error) { s.f.fails(&s.f.lost, err) }

// Recover implements [driver.Sink].
func (s sink[T]) Recover() { s.f.works(&s.f.lost, s.f.lost.Load()) }

// hand queues m for everybody who subscribed before it arrived. mu is held.
func (f *feed[T]) hand(m *Message[T]) {
	for s := range f.subs {
		if m.At.After(s.since) {
			s.push(m)
		}
	}
}

// Subscription is one reader's queue of a topic's messages.
type Subscription[T any] struct {
	// C receives the messages. It is closed when the subscription ends, by Close
	// or because the node closed, and yields what was queued before that.
	C <-chan Message[T]

	c       chan Message[T]
	f       *feed[T]
	since   time.Time // when the last message arrived that is from before it
	dropped atomic.Uint64
}

// push queues m, in place of the oldest message if there is no room. The feed's
// mu is held, which makes this the only sender on c.
func (s *Subscription[T]) push(m *Message[T]) {
	for {
		select {
		case s.c <- *m:
			return
		default:
		}
		select {
		case <-s.c:
			s.dropped.Add(1)
		default: // the reader made room meanwhile
		}
	}
}

// Dropped returns how many messages were lost because the reader fell behind
// and the queue was full.
func (s *Subscription[T]) Dropped() uint64 { return s.dropped.Load() }

// Close ends the subscription. For a [Stream], the last one to close stops
// receiving the topic, and gets the error if that goes wrong. Closing again
// does nothing.
func (s *Subscription[T]) Close() error { return s.f.unsubscribe(s) }
