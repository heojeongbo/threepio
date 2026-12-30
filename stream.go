package threepio

// Stream is every message of a topic, for whoever is subscribed to it. The
// topic is received only while somebody is.
//
// It is safe for concurrent use.
type Stream[T any] struct {
	*endpoint
	f *feed[T]
}

// NewStream declares that the program reads the messages of t.
//
// The name of t may be a pattern, for topics whose names are not known
// beforehand: "room/{id}/light" is one topic to read, and [Message.Name] says
// which room it was. It takes a driver that can find such topics.
func NewStream[T any](n *Node, t Topic[T], opts ...Option) *Stream[T] {
	f := newFeed(n, t, false, opts)
	f.declare(f.topic)
	return &Stream[T]{endpoint: f.endpoint, f: f}
}

// Subscribe queues the messages from now on for one reader, buffer of them at
// most and at least one. A reader that falls further behind loses the oldest,
// which [Subscription.Dropped] counts: it never holds up the transport or
// another reader. Messages can arrive several at once however evenly they were
// sent, so a reader that wants every one needs room for that many.
//
// On a retained topic it first queues the last message, of each topic if the
// name is a pattern, which takes room for as many. They arrive once more after a lost
// connection, since another may have been missed. One is not among them once the
// transport has said that it was deleted, which it may not, as [State.Get] explains.
// Whoever has subscribed before that is not told.
//
// It does not wait for the transport, which can take a moment to begin. What is
// sent in that moment may not arrive, even if this program sends it.
//
// The first subscription starts receiving the topic and the last to close stops
// it, so every one has to be closed. If the transport cannot start, that is the error
// here and not in that of [Node.Open], and the next Subscribe tries again.
func (s *Stream[T]) Subscribe(buffer int) (*Subscription[T], error) { return s.f.subscribe(buffer) }
