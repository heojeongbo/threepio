package threepio

import (
	"cmp"
	"context"
	"errors"
	"math"
	"time"
)

// NeverStale is for a [State] that stands until the next one: a topic
// published only when it changes, where silence means that nothing did. Mind
// that silence also is what a sender that died sounds like, and a connection that is
// lost, of which [Hooks.Failing] is told.
const NeverStale time.Duration = math.MaxInt64

var (
	errStaleAfter = errors.New("staleAfter has to be more than nothing")
	errRetained   = errors.New("the last message of a retained topic may be of any age when it arrives, so only NeverStale is true of it")
)

// State is the newest message of a topic: what is true now, whoever asks and
// whenever. The topic is received from [Node.Open] on.
//
// It is safe for concurrent use.
type State[T any] struct {
	*endpoint
	f          *feed[T]
	staleAfter time.Duration
}

// NewState declares that the program needs the newest message of t.
//
// A message older than staleAfter is not current any more: a sensor that went
// quiet is not one that still reads the same. How long that takes depends on how
// often the topic is published, so there is no default, and leaving it out is
// refused. It counts from when the message arrived, by this program's clock.
//
// Messages are decoded one after another as they arrive. If that takes longer than the
// next one takes to come, they wait where this package does not see them, more and more
// of them, and the newest that has arrived is ever older than it seems.
//
// [NeverStale] is for a topic published on change, and the only choice for a
// retained one. Its last message may have been sent long before it arrives, and
// only the message itself could say when.
func NewState[T any](n *Node, t Topic[T], staleAfter time.Duration, opts ...Option) *State[T] {
	f := newFeed(n, t, true, opts)
	f.declare(func() error {
		switch {
		case staleAfter <= 0:
			return errStaleAfter
		case f.ep.Retained && staleAfter != NeverStale:
			return errRetained
		}
		return cmp.Or(f.topic(), f.concrete())
	})
	return &State[T]{endpoint: f.endpoint, f: f, staleAfter: staleAfter}
}

// Get returns the newest message if it is current. ok is false if it has gone
// stale, if none has arrived yet, if the node is not open, and if the topic cannot be
// used, of which Err says why. Do not change the message: everybody who reads the topic
// shares it.
//
// One that cannot be decoded, which [Hooks.Failing] is told, takes the place of none. And
// time counts only while the machine runs: once one has been asleep, what is there may be as
// much older.
//
// On a retained topic ok is also false once the transport says that the last
// message was deleted. It may never say so of one that was deleted while there was no
// connection, or that has expired. Get goes on returning that one, even once there
// is a connection again.
func (s *State[T]) Get() (v *T, ok bool) {
	m, ok := s.Last()
	if !ok || time.Since(m.At) > s.staleAfter {
		return nil, false
	}
	return m.Value, true
}

// Last returns the newest message however old it is, for a reader with an idea
// of its own of what is too old. ok is false if there is none: see [State.Get].
func (s *State[T]) Last() (m Message[T], ok bool) {
	if newest := s.f.newest.Load(); newest != nil {
		return *newest, true
	}
	return m, false
}

// Wait returns the newest message as soon as there is one that arrived after
// the given time. A zero time takes the one that is there, however old it is, or waits
// for the first. It fails when ctx or the node ends first, and if the topic cannot be
// used, which before [Node.Open] none can.
//
// It is for reading back what was just changed, where the message that is there
// is the one from before:
//
//	seen, _ := mode.Last()
//	... change the mode
//	m, err := mode.Wait(ctx, seen.At)
//
// Take the time from the message, as here, rather than from the clock: another may arrive
// within the same step of that. On a topic published periodically, a message can arrive
// after the change and still have been sent before it. So can the last one of a retained
// topic, which arrives once more after a lost connection. Wait again until the change shows.
func (s *State[T]) Wait(ctx context.Context, after time.Time) (Message[T], error) {
	if err := s.Err(); err != nil {
		return Message[T]{}, err
	}
	if err := s.n.enter(); err != nil {
		return Message[T]{}, s.wrap(err)
	}
	defer s.n.busy.Done()
	for {
		m, next := s.f.after(after)
		if m != nil {
			return *m, nil
		}
		select {
		case <-next:
		case <-ctx.Done():
			return Message[T]{}, s.wrap(context.Cause(ctx))
		case <-s.n.ctx.Done():
			return Message[T]{}, s.wrap(ErrClosed)
		}
	}
}

// Subscribe also queues every message from now on for one reader, as
// [Stream.Subscribe] does. A message is what Get returns before anybody
// receives it, so a reader woken by one never finds an older one there.
func (s *State[T]) Subscribe(buffer int) (*Subscription[T], error) { return s.f.subscribe(buffer) }
