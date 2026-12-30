package drivertest

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/heojeongbo/threepio/driver"
)

// Codec is the codec of a driver for [Suite.Encoding].
type Codec struct {
	driver.Codec
	next atomic.Pointer[func() error]
}

// Encoding has f called when something is encoded next, and has that fail with what f returns.
func (c *Codec) Encoding(f func() error) { c.next.Store(&f) }

// Marshal implements [driver.Codec].
func (c *Codec) Marshal(v any) ([]byte, error) {
	if f := c.next.Swap(nil); f != nil {
		if err := (*f)(); err != nil {
			return nil, err
		}
	}
	return c.Codec.Marshal(v)
}

// givenUpEncoded gives up each message, each request and each answer while it is encoded, which is after a
// driver may have looked whether that has happened.
func (p *pair[M, Req, Res]) givenUpEncoded() {
	giveUp := func() (ctx context.Context, cancel func()) {
		ctx, cancel = context.WithCancel(p.t.Context())
		p.Encoding(func() error { cancel(); return nil })
		return ctx, cancel
	}
	// notSent has do give up what it does for each number.
	notSent := func(what string, do func(ctx context.Context, i int) error) {
		p.t.Helper()
		for i := range messages {
			ctx, cancel := giveUp()
			err := p.returns(what, func() error { return do(ctx, i+1) })
			cancel()
			if !errors.Is(err, driver.ErrNotSent) {
				p.t.Fatalf("%s was given up while it encoded, and returned %v, which does not wrap driver.ErrNotSent", what, err)
			}
		}
		time.Sleep(p.Settle)
	}
	var send driver.Send
	var receive driver.Receive
	if p.Topic.Name != "" {
		send, receive = p.publisher(p.Topic), p.subscriber(p.Topic, driver.Reading{})
	}
	var call driver.Call
	var handled tally
	var late atomic.Bool // whether answers are given up
	said := make(chan error, 1)
	if p.Procedure.Name != "" {
		call = p.caller(p.Procedure)
		p.serveByHand(p.Procedure, func(req *Req, m driver.Message, answer driver.Answer) {
			i := which(req, p.Request, p.Equal)
			if handled.add(i); i == 0 || !late.Load() {
				p.reply(req, m, answer)
				return
			}
			ctx, cancel := giveUp()
			defer cancel()
			said <- answer(ctx, p.Response(req), nil)
		})
	}
	p.open()

	if send != nil {
		h := p.follow(receive)
		p.reaches("the topic", send, h)
		notSent("Send", sends(send, p.Message))
		if got := h.messages(); len(got) > 0 {
			p.t.Fatalf("messages were given up while they were encoded, and these arrived: %v", got)
		}
	}
	if call == nil {
		return
	}
	p.connectProcedure(call)
	time.Sleep(p.Settle)
	notSent("a call", asks(call, p.Request))
	notSent("a call that is to go on once it has left", func(asker context.Context, i int) error {
		_, err := p.askThrough(asker, call, p.Request(i))
		return err
	})
	for i := range messages {
		if handled.of(i+1) > 0 {
			p.t.Fatalf("a request was given up while it was encoded, and handled")
		}
	}
	late.Store(true)
	c := p.background(call, p.Request(1))
	err := p.returns("Answer", func() error { return <-said })
	time.Sleep(p.Settle)
	if got := p.giveUp(c); got == nil || err == nil {
		p.t.Fatalf("an answer was given up while it was encoded: Answer returned %v, and the call %v", err, got)
	}
}

// unencodable has a message, a request and a response that cannot be encoded.
func (p *pair[M, Req, Res]) unencodable() {
	next := func() { p.Encoding(func() error { return errors.New("it cannot be encoded") }) }
	both := p.both()
	if both.call != nil {
		both.serves.f = func(req *Req) (*Res, error) {
			if p.Equal(req, p.Request(2)) {
				next()
			}
			return p.Response(req), nil
		}
	}
	p.open()
	both.start()
	both.work()
	if both.send != nil {
		next()
		if err := p.try(both.send, p.Message(1)); !errors.Is(err, driver.ErrNotSent) {
			p.t.Fatalf("a message could not be encoded, and Send returned %v, which does not wrap driver.ErrNotSent", err)
		}
	}
	if both.call == nil {
		return
	}
	next()
	if _, err := p.ask(both.call, p.Request(1)); !errors.Is(err, driver.ErrNotSent) {
		p.t.Fatalf("a request could not be encoded, and the call returned %v, which does not wrap driver.ErrNotSent", err)
	}
	ctx, cancel := p.within(p.aMoment())
	defer cancel()
	if err := p.returns("the call", func() error { return asked(ctx, both.call, p.Request(2)) }); err == nil || errors.Is(err, driver.ErrNotSent) {
		p.t.Fatalf("a request was handled whose response could not be encoded, and the call returned %v, which is not to be nil, nor to wrap driver.ErrNotSent", err)
	}
}
