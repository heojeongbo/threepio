// Package faulty makes a driver misbehave, to test what comes of it.
package faulty

import (
	"context"

	"github.com/heojeongbo/threepio/driver"
)

// Driver is a driver that does what the one it embeds does, except for what its
// fields change. Each is given what the embedded driver would have done.
type Driver struct {
	driver.Driver

	OnDeclare func(ep *driver.Endpoint) error
	OnOpen    func(ctx context.Context, next func(context.Context) error) error
	OnClose   func(next func() error) error
	OnSend    func(next driver.Send) driver.Send
	OnReceive func(next driver.Receive) driver.Receive
	OnCall    func(next driver.Call) driver.Call
	OnHandle  func(next driver.Handler) driver.Handler
}

var (
	_ driver.Publisher  = Driver{}
	_ driver.Subscriber = Driver{}
	_ driver.Caller     = Driver{}
	_ driver.Server     = Driver{}
)

// On returns f with d as the driver it embeds.
func (f Driver) On(d driver.Driver) Driver {
	f.Driver = d
	return f
}

// Open implements [driver.Driver].
func (f Driver) Open(ctx context.Context) error {
	if f.OnOpen != nil {
		return f.OnOpen(ctx, f.Driver.Open)
	}
	return f.Driver.Open(ctx)
}

// Close implements [driver.Driver].
func (f Driver) Close() error {
	if f.OnClose != nil {
		return f.OnClose(f.Driver.Close)
	}
	return f.Driver.Close()
}

// DeclarePublisher implements [driver.Publisher].
func (f Driver) DeclarePublisher(ep driver.Endpoint) (driver.Send, error) {
	if err := f.declare(&ep); err != nil {
		return nil, err
	}
	send, err := driver.DeclarePublisher(f.Driver, ep)
	if f.OnSend != nil {
		send = f.OnSend(send)
	}
	return send, err
}

// DeclareSubscriber implements [driver.Subscriber].
func (f Driver) DeclareSubscriber(ep driver.Endpoint, r driver.Reading) (driver.Receive, error) {
	if err := f.declare(&ep); err != nil {
		return nil, err
	}
	receive, err := driver.DeclareSubscriber(f.Driver, ep, r)
	if f.OnReceive != nil {
		receive = f.OnReceive(receive)
	}
	return receive, err
}

// DeclareCaller implements [driver.Caller].
func (f Driver) DeclareCaller(ep driver.Endpoint) (driver.Call, error) {
	if err := f.declare(&ep); err != nil {
		return nil, err
	}
	call, err := driver.DeclareCaller(f.Driver, ep)
	if f.OnCall != nil {
		call = f.OnCall(call)
	}
	return call, err
}

// DeclareServer implements [driver.Server].
func (f Driver) DeclareServer(ep driver.Endpoint, h driver.Handler) error {
	if err := f.declare(&ep); err != nil {
		return err
	}
	if f.OnHandle != nil {
		h = f.OnHandle(h)
	}
	return driver.DeclareServer(f.Driver, ep, h)
}

func (f Driver) declare(ep *driver.Endpoint) error {
	if f.OnDeclare != nil {
		return f.OnDeclare(ep)
	}
	return nil
}

// Deliver returns an OnReceive that has f deliver every message to s.
func Deliver(f func(s driver.Sink, m driver.Message)) func(driver.Receive) driver.Receive {
	return func(next driver.Receive) driver.Receive {
		return func(s driver.Sink) (func() error, error) { return next(sink{s, f}) }
	}
}

// Handle returns an OnHandle that has f handle every request, with the handler
// that would have at hand.
func Handle(f func(ctx context.Context, h driver.Handler, req driver.Message, answer driver.Answer)) func(driver.Handler) driver.Handler {
	return func(next driver.Handler) driver.Handler { return handler{next, f} }
}

type handler struct {
	driver.Handler
	f func(ctx context.Context, h driver.Handler, req driver.Message, answer driver.Answer)
}

func (h handler) Handle(ctx context.Context, req driver.Message, answer driver.Answer) {
	h.f(ctx, h.Handler, req, answer)
}

type sink struct {
	driver.Sink
	f func(s driver.Sink, m driver.Message)
}

func (s sink) Deliver(m driver.Message) { s.f(s.Sink, m) }
