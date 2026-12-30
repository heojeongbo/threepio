// Package driver is what a transport implements to carry threepio's messages.
//
// Programs import package threepio. This package is for whoever connects it to
// one more transport, as database/sql/driver is for whoever writes a database
// driver. docs/DRIVERS.md walks through writing one, and package drivertest
// checks the result.
//
// # What a driver implements
//
// [Driver] is required and only connects and disconnects. What the transport
// can do beyond that is said by also implementing any of [Publisher],
// [Subscriber], [Caller] and [Server]. An operation a driver does not implement
// is refused where a program declares it, so a transport with no notion of a
// procedure is a complete driver without one.
//
// # What a driver can rely on
//
// Package threepio calls a driver in one order, so that a driver has no
// lifecycle of its own to defend:
//
//   - Every endpoint is declared before Open, one at a time.
//   - Nothing declared is used before Open has returned nil. After that, several
//     goroutines may use the endpoints at once.
//   - Close is called once, whether or not Open was called or succeeded, and
//     not while Open runs.
//   - Whether ctx has ended is looked at before Open is called, and again after it. So
//     Open only has to when it waits for something.
//   - Every message, request and answer is decoded by the package. What a program's own
//     decoder says is never taken for what became of a request.
//   - When Close is called, every [Send] and [Call] has returned, every
//     subscription has been stopped, and every request that a handler has taken has been
//     answered. Nothing of that starts afterwards. A request that still comes in is refused,
//     so an [Answer] can be under way by then, or begin.
//
// # What a driver must do
//
//   - Refuse at declaration what the transport cannot do, with an error that wraps
//     [errors.ErrUnsupported]. An endpoint that is accepted and then quietly
//     treated as something less is the failure this package exists to prevent.
//   - Keep a topic and a procedure of the same name apart: they are two endpoints. A
//     transport with one kind of name gives each of the two names of its own, and takes
//     for a request only what says where the answer goes. A message that passes for one
//     has a program do what nobody asked for.
//   - Report [ErrNotSent] only when it is certain. See there.
//   - Ask ctx once more right before a message, a request or an answer is handed over.
//     Encoding it, and waiting for a turn, take their time, and what was given up by then
//     is not to leave: that is certain to be ErrNotSent.
//   - Have a [Send] and a [Call] end with their ctx, whatever they wait for. A network can
//     take nothing any more although nobody is told that the connection is lost, and few
//     client libraries end a write because of a ctx.
//   - Hold no lock while a message is delivered that they wait for whatever ctx says. A
//     [Sink] decodes, which can run code of the program. That is not supposed to use the
//     transport, see [Codec]. If it does, it need not get anywhere, but nothing may stand
//     still for good.
//   - Never have a program handle a request twice: neither send it again, nor let a
//     broker deliver it again. The other side may have acted on the first. That
//     several programs serve a procedure is another matter, see [Server].
//   - Hold back neither a request nor a message of a topic that is not retained
//     while there is nobody to take it. The other side acts on one when it
//     arrives, not when it was made, so one that would be late is given up as
//     [ErrNotSent]. Client libraries that reconnect by themselves often keep both.
//   - Let nothing that takes its time hold up anything else. A program may deal
//     with many others over one driver, and one of those that does not answer
//     must not delay what is sent to the rest.
//   - Reconnect by itself, and keep every subscription across it. A program sees
//     a lost connection as silence and as failed sends, never as a subscription
//     that has to be made again.
//   - Say so with [Sink.Fail] and [Handler.Fail] when there is no connection,
//     whether it was lost or has yet to be made, as soon as it notices, and with
//     [Sink.Recover] and [Handler.Recover] when there is one. A program that only
//     waits hears of either in no other way. A subscription that starts later is told
//     as well.
//   - Say so of a subscription or a procedure that a broker refuses, and of no other. That
//     one goes on failing for as long as it is refused, whatever becomes of the connection.
//   - Keep the last message of a retained topic across it too. [Send] takes one
//     while there is no connection, a broker that has forgotten it is given it
//     again, and a subscription that missed it hears it. A program sends one
//     only when something changes, so there is no next one to make up for it.
//   - Deliver [Deleted] to whoever receives a retained topic as one, once the transport says
//     that this message is gone, and give it to nobody any more. Otherwise it goes on being true
//     for a program that has read it, and for one that subscribes only now it is not.
//   - Say so when it closes if something that it has taken may not have arrived. See
//     [Driver].
package driver

import (
	"context"
	"time"
)

// Endpoint is something programs exchange messages over: a topic, which carries
// messages from whoever publishes to whoever subscribes, or a procedure, which
// answers requests. Both ends declare the same Endpoint.
type Endpoint struct {
	// Name is what the endpoint is called on the transport, such as
	// "greenhouse/temperature".
	//
	// The name of a topic that is only read may be a pattern. See [Match].
	Name string

	// Type names the message, for a transport that needs the name to find how
	// the message is laid out, or that compares it with the other side's. It is
	// empty where the transport has no use for it.
	Type string

	// Retained says the topic keeps its last message for whoever subscribes
	// later. It belongs on a topic published only when something changes, where
	// a late subscriber would otherwise hear nothing until the next change. A
	// procedure has no last message, and package threepio refuses one that says so.
	//
	// It is meant for a topic with one publisher, for as long as that is there.
	// Which message is the last one of several publishers, and whether it
	// outlives the program that sent it, is not the same on every transport.
	//
	// Nor is whether it can be deleted, which package threepio has no way to do. What is deleted by
	// other means is gone for whoever subscribes later, and for a State, if the driver hears of it:
	// see [Deleted].
	Retained bool

	// Procedure says that it is a procedure and not a topic, which can have the same name. It
	// is for whoever is told of an endpoint, such as a hook or a layer, and not for whoever
	// declares one: package threepio sets it, as do [DeclareCaller] and [DeclareServer], and
	// refuses a topic that says so.
	Procedure bool
}

// Reading is what a program needs of a topic it reads.
type Reading struct {
	// Every is how often the newest message is enough. Zero means every message
	// counts.
	//
	// It lets a driver do less work: poll only that often, or leave out
	// messages a newer one has replaced. The last message is not one of those,
	// however long nothing follows it. A driver with nothing to gain ignores
	// Every, and the program still gets no more than it asked for.
	Every time.Duration
}

// Driver connects one program to one transport. The package documentation says
// what it can rely on and what it must do.
type Driver interface {
	// Open connects to the transport.
	//
	// It fails for what waiting does not mend, such as an address that cannot be
	// parsed. A peer that is merely not there yet is no failure: Open returns
	// and the driver goes on connecting. Open gives up when ctx ends, and ctx
	// says nothing about what happens after Open has returned.
	Open(ctx context.Context) error

	// Close disconnects and releases everything the driver holds, declared
	// endpoints, messages and goroutines included. What [Send] and [Answer] have taken goes
	// out first, unless there is no connection, which Close does not wait for.
	//
	// It returns an error if some of that may not have arrived, as far as the driver can tell.
	// So it does if the connection is lost just then, if a broker does not say in time that it
	// has read all of it, and if there is the last message of a retained topic that has yet to
	// leave. It says nothing of what was on its way when a connection was lost before that:
	// [Sink.Fail] does, to a program that reads or serves anything.
	Close() error
}

// Publisher is a [Driver] that can send messages on a topic.
type Publisher interface {
	// DeclarePublisher prepares ep to be sent on.
	DeclarePublisher(ep Endpoint) (Send, error)
}

// Send sends v, a pointer to a message, and returns once the transport has
// taken it, which says nothing about anybody having received it.
//
// It may be called from several goroutines at once, and messages sent by one of
// them go out in that order. It keeps no reference to v after returning. It
// gives up when ctx ends, with an error that wraps ctx.Err() and not [context.Cause], as for a
// [Call]. What has not left by then does not any more, nor is it kept for later.
type Send func(ctx context.Context, v any) error

// Subscriber is a [Driver] that can receive the messages of a topic.
type Subscriber interface {
	// DeclareSubscriber prepares ep to be received, which starts with the
	// [Receive] it returns.
	DeclareSubscriber(ep Endpoint, r Reading) (Receive, error)
}

// Receive starts receiving into s, and the stop it returns ends that. It is
// called again only after stop has returned, so there is one [Sink] at a time.
//
// Neither waits for the other side: starting works while the connection is
// down, and takes effect once it is back. s may be called before Receive
// returns. Once stop has returned it is not called again, and a call in progress
// has been waited for. The same holds once Receive has returned an error, which
// leaves nothing to stop.
type Receive func(s Sink) (stop func() error, err error)

// Sink takes what a subscription receives. It is called by one goroutine at a
// time, and returns quickly: it decodes a message, and never waits for the program
// reading it.
type Sink interface {
	// Deliver takes one message. m is valid only until Deliver returns, so a
	// driver may reuse whatever m reads from.
	Deliver(m Message)

	// Fail reports that receiving has gone wrong, such as when the connection is lost or a
	// broker refuses the subscription. It lives on, and the next Deliver says that it works
	// again.
	Fail(err error)

	// Recover reports the same without a message, which may be long in coming: what
	// is sent from now on arrives. So it is for when the subscription is in place,
	// and not only the connection.
	//
	// That goes for one that starts while there is a connection too. The one before it
	// may have ended while it failed, which the program knows and the driver does not. So
	// it may also be called if nothing has failed.
	Recover()
}

// Message is a message, a request or an answer as it came off the transport.
type Message interface {
	// Name is the topic or procedure it arrived on, which for a pattern is the
	// name that matched.
	Name() string

	// Decode reads the message into v, a pointer. What it leaves in v refers to
	// nothing the driver will reuse.
	Decode(v any) error
}

// Caller is a [Driver] that can send requests to a procedure.
type Caller interface {
	// DeclareCaller prepares ep to be called.
	DeclareCaller(ep Endpoint) (Call, error)
}

// Call sends req, a pointer to a request, waits for the answer to it and returns that,
// for the caller to decode. The answer is the caller's: other than what a [Sink] is
// given, it stays as it is. What it is called by its Name makes no difference.
//
// It may be called from several goroutines at once. Each gets the answer to its
// own request, and none waits for that of another. It keeps no reference to req after
// returning.
//
// When ctx ends first it returns at once, with an error that wraps ctx.Err(); an answer
// that arrives after that is dropped. It does not wrap [context.Cause], which is the
// program's own, and can be what became of another request. A request that has not left
// by then does not any more, which the driver makes sure of with [Leaving].
//
// An error says what is known about the request. One that wraps [ErrNotSent]
// says that nobody got it and nobody will, one that wraps [ErrRefused] that the
// other side answered with an error, and any other that nobody knows whether the
// other side acted on it.
type Call func(ctx context.Context, req any) (Message, error)

// Server is a [Driver] that can answer the requests sent to a procedure.
type Server interface {
	// DeclareServer has h handle the requests to ep, from Open until Close.
	//
	// Several programs may serve ep. Each request is for one of them, where the
	// transport has a way to do that. Where it has none, each handles it, once.
	DeclareServer(ep Endpoint, h Handler) error
}

// Handler takes the requests to a procedure. Unlike a [Sink] it may be called by
// several goroutines at once.
type Handler interface {
	// Handle has one request answered: it calls answer once, and returns after
	// that. req is valid until it does.
	//
	// It may take its time, and a driver does not wait for it: not to deliver
	// messages, and not to hand over the next request.
	//
	// ctx carries what came with the request, such as a trace. It makes no
	// difference when it ends.
	Handle(ctx context.Context, req Message, answer Answer)

	// Fail reports that requests do not arrive, such as when a broker refuses the
	// procedure. The next one that is answered says that they do again. If that has
	// come before, and is only handled now, call Fail once more after it.
	Fail(err error)

	// Recover reports the same without a request, as [Sink.Recover] does.
	Recover()
}

// Answer sends the answer to one request: res, a pointer to the response, or err
// if there is none.
//
// Like [Send] it returns once the transport has taken it, and gives up when ctx
// ends: an answer that has not left by then does not any more. What it returns is why
// it did not get out, which is for the program that answered to know.
//
// err reaches the caller as [ErrRefused] on a transport that can say so. On one
// that cannot, nothing is sent, and the caller waits until it gives up. The same goes
// for a res that cannot be encoded: the request has been acted on by then, so it is
// not for the caller to hear that it was not sent.
type Answer func(ctx context.Context, res any, err error) error
