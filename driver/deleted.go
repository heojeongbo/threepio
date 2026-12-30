package driver

// Deleted is the [Message] that says of a retained topic that its last message is gone, as whoever
// publishes one can have it be on some transports. A driver delivers it like any other, where in the
// order of the messages it belongs.
//
// That it is a message at all is so that nothing overtakes it, and so that a [Layer] that knows nothing
// of it hands it on.
type Deleted struct {
	// Topic is what Name returns.
	Topic string
}

var _ Message = Deleted{}

// Name implements [Message].
func (m Deleted) Name() string { return m.Topic }

// Decode implements [Message]. There is nothing to decode, and it returns [ErrDeleted].
func (Deleted) Decode(any) error { return ErrDeleted }
