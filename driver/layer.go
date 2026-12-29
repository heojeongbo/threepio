package driver

import (
	"errors"
	"fmt"
)

// Layer is a [Driver] in front of another one. It implements the operations it
// changes and leaves the rest to Next, whose own are found through it: see
// [Find].
//
// What it does not know of goes past it, and so will what this package has yet to get.
// That is wrong for one that is there to keep something from happening. Such a one is a
// Driver without a Next, and so no Layer: a program gets what it implements, and nothing
// else.
type Layer interface {
	Driver

	// Next is the driver behind this one.
	Next() Driver
}

// Find returns the first of d and the drivers behind it that is a C.
//
// It is how an operation is looked up, so a [Layer] that says nothing about
// calls does not take them away from the driver behind it. A program can use it
// the same way, for something only one driver offers.
func Find[C any](d Driver) (c C, ok bool) {
	for {
		if c, ok = d.(C); ok {
			return c, true
		}
		l, more := d.(Layer)
		if !more {
			return c, false
		}
		d = l.Next()
	}
}

// DeclarePublisher declares ep on the [Publisher] in d, and fails with
// [errors.ErrUnsupported] if there is none.
func DeclarePublisher(d Driver, ep Endpoint) (Send, error) {
	p, ok := Find[Publisher](d)
	if !ok {
		return nil, unsupported("publish")
	}
	return p.DeclarePublisher(ep)
}

// DeclareSubscriber declares ep on the [Subscriber] in d, and fails with
// [errors.ErrUnsupported] if there is none.
func DeclareSubscriber(d Driver, ep Endpoint, r Reading) (Receive, error) {
	s, ok := Find[Subscriber](d)
	if !ok {
		return nil, unsupported("subscribe")
	}
	return s.DeclareSubscriber(ep, r)
}

// DeclareCaller declares ep on the [Caller] in d, as a procedure, and fails with
// [errors.ErrUnsupported] if there is none.
func DeclareCaller(d Driver, ep Endpoint) (Call, error) {
	c, ok := Find[Caller](d)
	if !ok {
		return nil, unsupported("call")
	}
	ep.Procedure = true
	return c.DeclareCaller(ep)
}

// DeclareServer declares ep on the [Server] in d, as a procedure, and fails with
// [errors.ErrUnsupported] if there is none.
func DeclareServer(d Driver, ep Endpoint, h Handler) error {
	s, ok := Find[Server](d)
	if !ok {
		return unsupported("serve")
	}
	ep.Procedure = true
	return s.DeclareServer(ep, h)
}

func unsupported(op string) error {
	return fmt.Errorf("the transport does not %s: %w", op, errors.ErrUnsupported)
}
