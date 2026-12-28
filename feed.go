package threepio

import (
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

	// newest is written under mu and read without it, so that reading the state
	// of something waits for nobody.
	newest atomic.Pointer[Message[T]]

	// mu guards what a delivery touches, and is held only as long as that takes.
	mu    sync.Mutex
	kept  map[string]*Message[T] // the newest under each name, if the topic is retained
	next  chan struct{}          // closed by the next message, if anybody waits for it
	subs  map[*Subscription[T]]struct{}
	paces map[string]*pace[T] // by name, if there is an Every to keep
}

// pace is how far one topic is with what the program wants of it.
type pace[T any] struct {
	due     time.Time   // when the next message is, going by Every
	waiting *Message[T] // the newest that came too soon for that
}

func newFeed[T any](n *Node, t Topic[T], always bool, opts []Option, check func(e *endpoint) error) *feed[T] {
	f := &feed[T]{
		always: always,
		kept:   map[string]*Message[T]{},
		subs:   map[*Subscription[T]]struct{}{},
		paces:  map[string]*pace[T]{},
	}
	f.endpoint = n.declare("subscribe", Endpoint(t), opts, check, func(e *endpoint) (err error) {
		if f.receive, err = driver.DeclareSubscriber(n.d, e.ep, e.reading); err != nil {
			return err
		}
		n.feeds = append(n.feeds, f)
		return nil
	})
	return f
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

	f.mu.Lock()
	defer f.mu.Unlock()
	for s := range f.subs {
		f.end(s)
	}
	return err
}

// start starts receiving, unless that is under way. gate is held.
func (f *feed[T]) start() (err error) {
	if f.stop == nil {
		f.stop, err = f.receive(sink[T]{f})
	}
	return err
}

// halt stops receiving, if that is under way, and forgets what was received.
// gate is held.
func (f *feed[T]) halt() error {
	if f.stop == nil {
		return nil
	}
	err := f.stop()
	f.stop = nil

	f.mu.Lock()
	defer f.mu.Unlock()
	f.newest.Store(nil)
	clear(f.kept)
	clear(f.paces)
	if err != nil {
		return f.wrap(err)
	}
	return nil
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
	if m := f.newest.Load(); m != nil {
		s.since = m.At
	}
	inOrder := func(a, b *Message[T]) int { return a.At.Compare(b.At) }
	for _, m := range slices.SortedFunc(maps.Values(f.kept), inOrder) {
		s.push(m)
	}
	f.mu.Unlock()

	if err := f.start(); err != nil {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.end(s)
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
	msg := &Message[T]{Value: new(T), Name: m.Name(), At: time.Now()}
	if err := m.Decode(msg.Value); err != nil {
		f.fails(fmt.Errorf("decode the message: %w", err))
		return
	}
	f.works()

	f.mu.Lock()
	defer f.mu.Unlock()
	// Two messages can arrive within one step of the clock, and State.Wait tells
	// messages apart by when they arrived.
	if last := f.newest.Load(); last != nil && !msg.At.After(last.At) {
		msg.At = last.At.Add(1)
	}
	f.newest.Store(msg)
	if f.ep.Retained {
		f.kept[msg.Name] = msg
	}
	if f.next != nil {
		close(f.next)
		f.next = nil
	}
	f.hand(msg)
}

// Fail implements [driver.Sink].
func (s sink[T]) Fail(err error) { s.f.fails(err) }

// hand queues m for everybody who subscribed before it arrived, or has it wait if
// the program does not want it yet. mu is held.
func (f *feed[T]) hand(m *Message[T]) {
	if len(f.subs) == 0 || f.reading.Every > 0 && f.early(m) {
		return
	}
	for s := range f.subs {
		if m.At.After(s.since) {
			s.push(m)
		}
	}
}

// early reports whether m has come too soon after the last one that was handed
// out. If so it waits, in place of any other that does. mu is held.
func (f *feed[T]) early(m *Message[T]) bool {
	p := f.paces[m.Name]
	if p == nil {
		p = &pace[T]{}
		f.paces[m.Name] = p
	}
	if p.waiting != nil {
		p.waiting = m
		return true
	}
	// What is sent just as often as it is wanted comes a little sooner or later than
	// it is due, and is not to wait for that.
	now := time.Now()
	if from := p.due.Add(-f.reading.Every / 2); now.Before(from) {
		p.waiting = m
		time.AfterFunc(from.Sub(now), func() { f.resume(p) })
		return true
	}
	if p.due.Before(now) {
		p.due = now
	}
	p.due = p.due.Add(f.reading.Every)
	return false
}

// resume hands out what has waited, unless receiving has been stopped meanwhile.
func (f *feed[T]) resume(p *pace[T]) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if m := p.waiting; f.paces[m.Name] == p {
		p.waiting = nil
		f.hand(m)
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
