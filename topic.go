package threepio

import (
	"strings"
	"time"

	"github.com/heojeongbo/threepio/driver"
)

// Endpoint names a topic or a service on a transport.
type Endpoint = driver.Endpoint

// Topic is an [Endpoint] whose messages are T.
//
// It is the one place a name is bound to a message type, so it belongs in a
// variable that every program using the topic shares:
//
//	var Temperature = threepio.Topic[Reading]{Name: "/greenhouse/temperature"}
//
// An Endpoint from elsewhere is converted: threepio.Topic[Reading](ep).
type Topic[T any] driver.Endpoint

// Under returns t as one of several things of the same kind has it, with its
// name after prefix: Temperature.Under("/house/3") is
// "/house/3/greenhouse/temperature".
//
// It is how a program that deals with many of them declares the same endpoints
// for each. Under("/house/{id}") is the pattern that reads them all.
func (t Topic[T]) Under(prefix string) Topic[T] {
	t.Name = join(prefix, t.Name)
	return t
}

// Service is an [Endpoint] that answers a Req with a Res. Like a [Topic] it
// belongs in a variable both sides share.
type Service[Req, Res any] driver.Endpoint

// Under returns s as one of several things of the same kind has it, as
// [Topic.Under] does.
func (s Service[Req, Res]) Under(prefix string) Service[Req, Res] {
	s.Name = join(prefix, s.Name)
	return s
}

func join(prefix, name string) string {
	return strings.TrimSuffix(prefix, "/") + "/" + strings.TrimPrefix(name, "/")
}

// Message is one message as it arrived.
type Message[T any] struct {
	// Value is shared by everybody who reads the topic. Do not change it.
	Value *T

	// Name is the topic the message arrived on. For a pattern it is the name
	// that matched.
	Name string

	// At is when it arrived, by this program's clock. It is later than that of
	// every message that arrived before.
	At time.Time
}
