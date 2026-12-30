package threepio

import (
	"strings"
	"time"

	"github.com/heojeongbo/threepio/driver"
)

// Endpoint names a topic or a procedure on a transport.
type Endpoint = driver.Endpoint

// Topic is an [Endpoint] whose messages are T.
//
// It is the one place a name is bound to a message type, so it belongs in a
// variable that every program using the topic shares:
//
//	var Temperature = threepio.Topic[Reading]{Name: "greenhouse/temperature"}
//
// Two programs that bind the name to different types are not told so by this
// package, which sees one of them. Where they cannot share the variable, Type names
// the message for a transport that compares it, and a strict [driver.Codec] refuses
// what does not fit.
//
// T can have code of its own to decode it, such as an UnmarshalJSON. That runs where
// messages arrive, so like a hook it returns quickly and uses no node on that transport.
// What else it takes to make sense of a message, such as how far a sensor is off, is asked
// for where the message is read. See the example of [Stream].
//
// An Endpoint from elsewhere is converted: threepio.Topic[Reading](ep).
type Topic[T any] driver.Endpoint

// Under returns t as one of several things of the same kind has it, with its
// name after prefix: Temperature.Under("house/3") is
// "house/3/greenhouse/temperature".
//
// It is how a program that deals with many of them declares the same endpoints
// for each. Under("house/{id}") is the pattern that reads them all.
func (t Topic[T]) Under(prefix string) Topic[T] {
	t.Name = join(prefix, t.Name)
	return t
}

// Procedure is an [Endpoint] that answers a Req with a Res. Like a [Topic] it
// belongs in a variable both sides share.
type Procedure[Req, Res any] driver.Endpoint

// Under returns p as one of several things of the same kind has it, as
// [Topic.Under] does.
func (p Procedure[Req, Res]) Under(prefix string) Procedure[Req, Res] {
	p.Name = join(prefix, p.Name)
	return p
}

func join(prefix, name string) string {
	if prefix == "" || name == "" { // which stays without one, for Open to find
		return name
	}
	return strings.TrimSuffix(prefix, "/") + "/" + strings.TrimPrefix(name, "/")
}

// Message is one message as it arrived.
type Message[T any] struct {
	// Value is shared by everybody who reads the topic. Do not change it.
	Value *T

	// Name is the topic the message arrived on. For a pattern it is the name
	// that matched.
	Name string

	// At is when it arrived, by this program's clock. Of all that one [State] or [Stream]
	// has received, it is later than that of every message that arrived before.
	At time.Time
}
