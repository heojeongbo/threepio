package drivertest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/heojeongbo/threepio/driver"
)

// connectedLater starts both programs before there is a connection.
func (p *pair[M, Req, Res]) connectedLater() {
	both := p.both()
	mend := p.interrupt()
	p.open()
	both.start()
	mend()
	both.work()
}

// saysSo has nothing arrive once the connection is mended, so that nobody but the
// driver can say that it is back.
func (p *pair[M, Req, Res]) saysSo() {
	both := p.both()
	p.open()
	both.start()
	both.work()
	both.r.Recover() // which leaves out what it said on the way there
	p.serving.Recover()

	mend := p.interrupt()
	time.Sleep(p.Settle) // until the drivers know
	receiving, serving := both.r.failing(), p.serving.failing()
	mend()
	if !receiving && !serving {
		p.t.Skipf("the driver does not say that the connection is lost")
	}
	for _, one := range []struct {
		who string
		*trouble
	}{{"a sink", &both.r.trouble}, {"a handler", &p.serving}} {
		if !p.await(func() bool { return !one.failing() }) {
			p.t.Fatalf("the connection is back, and the driver has not told %s so within %v%s", one.who, p.Patience, one.why())
		}
	}

	if receiving {
		p.arrivesNow(both.send, both.r)
	}
}

// arrivesNow checks that what is sent from now on reaches r, as the driver has said, so once
// is enough.
func (p *pair[M, Req, Res]) arrivesNow(send driver.Send, r *recorder[M]) {
	p.t.Helper()
	r.forget()
	p.ready(send)
	if !p.await(r.connected.Load) {
		p.t.Fatalf("the driver has said that the connection is back, and what was sent after that did not arrive within %v", p.Patience)
	}
}

// toldLater does what startsLater says twice, the second time while somebody else goes on
// reading the topic: a driver may ask a broker for it only once, however many do.
func (p *pair[M, Req, Res]) toldLater() {
	send := p.publisher(p.Topic)
	receive, other := p.subscriber(p.Topic, driver.Reading{}), p.subscriber(p.Topic, driver.Reading{})
	p.open()
	p.startsLater(send, receive, p.recorder())

	stays := p.start(other)
	p.connect(send, stays)
	p.startsLater(send, receive, stays)
}

// startsLater ends a subscription that fails. It starts it again while there is no
// connection, and once that is back. Whoever reads the topic takes it for one that fails
// until it is told otherwise. The driver does not know that, so it has to say of every
// subscription when it is in place.
func (p *pair[M, Req, Res]) startsLater(send driver.Send, receive driver.Receive, stays *recorder[M]) {
	p.t.Helper()
	r := p.recorder()
	var mend func()
	p.during(receive, r, func() {
		p.connect(send, r)
		r.Recover() // as in saysSo
		stays.Recover()
		mend = p.interrupt()
		time.Sleep(p.Settle) // until the driver knows
	})
	if !r.failing() {
		mend()
		p.t.Skipf("the driver does not say that the connection is lost")
	}
	p.late(receive, func(r *recorder[M]) {
		if !p.await(r.failing) {
			p.t.Fatalf("there is no connection, and a subscription that has started since is not told so within %v", p.Patience)
		}
	})
	mend()
	p.ready(send)
	p.await(func() bool { return !stays.failing() })
	time.Sleep(p.Settle) // until the driver has told everybody whom it tells of that

	p.during(receive, r, func() {
		if !p.await(func() bool { return !r.failing() }) {
			p.t.Fatalf("the connection is back, and a subscription that has started since is not told so within %v%s", p.Patience, r.why())
		}
		p.arrivesNow(send, r)
	})
}

func (p *pair[M, Req, Res]) reconnected() {
	send, receive := p.publisher(p.Topic), p.subscriber(p.Topic, driver.Reading{})
	// What one program has held back, the other one hears only if it is connected
	// again first. There is no telling which will be, so both send.
	var reply driver.Send
	var listen driver.Receive
	p.theOtherWay(func() {
		reply, listen = p.publisher(p.Topic), p.subscriber(p.Topic, driver.Reading{})
	})
	p.open()
	r, l := p.start(receive), p.start(listen)
	p.connect(send, r)
	p.connect(reply, l)

	mend := p.interrupt()
	time.Sleep(p.Settle) // until the drivers know
	// This fails, or is lost, but it does not wait for longer than ctx. That one
	// has no deadline, just as when a node closes.
	ctx, cancel := context.WithCancel(p.t.Context())
	time.AfterFunc(p.Settle, cancel)
	_ = p.returns("Send", func() error {
		p.flood(ctx, send)
		p.flood(ctx, reply)
		return nil
	})
	// What arrives all the same is on a connection that has not been lost.
	time.Sleep(p.Settle)
	r.forget()
	l.forget()
	mend()

	p.connect(send, r)
	p.connect(reply, l)
	if late := append(r.messages(), l.messages()...); len(late) > 0 {
		p.t.Fatalf("%d messages were sent while there was no connection, and came when it was back, the first of them %+v", len(late), late[0])
	}
	p.expect(r, p.sendAll(send))
}

// handledOnce loses the connection while the handler is at request 1, which a
// broker delivers again if it waits for an acknowledgement, and makes request 2
// while there is none, whose caller goes on waiting.
func (p *pair[M, Req, Res]) handledOnce() {
	block := newGate()
	defer block.open()
	var before, during atomic.Int32
	handle := func(req *Req) (*Res, error) {
		switch {
		case p.Equal(req, p.Request(1)):
			before.Add(1)
			block.wait()
		case p.Equal(req, p.Request(2)):
			during.Add(1)
		}
		return p.Response(req), nil
	}
	call := p.caller(p.Procedure)
	p.serve(p.Procedure, handle)
	// As in reconnected.
	var callBack driver.Call
	p.theOtherWay(func() {
		callBack = p.caller(another(p.Procedure))
		p.serve(another(p.Procedure), handle)
	})
	p.open()
	p.connectProcedure(call)
	p.connectProcedure(callBack)

	first := p.background(call, p.Request(1))
	p.reached(block, "the request did not reach the handler", &p.serving)
	mend := p.interrupt()
	time.Sleep(p.Settle) // until the drivers know
	second, third := p.background(call, p.Request(2)), p.background(callBack, p.Request(2))
	p.sent(second, third)
	during.Store(0) // as in reconnected
	mend()

	p.connectProcedure(call)
	p.connectProcedure(callBack)
	block.open()
	time.Sleep(p.Settle) // for what was held back
	err, _, _ := p.giveUp(first), p.giveUp(second), p.giveUp(third)
	switch n := before.Load(); {
	case n > 1:
		p.t.Fatalf("one request was handled %d times", n)
	case errors.Is(err, driver.ErrNotSent):
		p.t.Fatalf("a request was being handled when the connection was lost, and its caller heard: %v", err)
	case during.Load() > 0:
		p.t.Fatalf("a request made while there was no connection was handled when it was back")
	}
}

func (p *pair[M, Req, Res]) closedApart() {
	both := p.both()
	p.open()
	both.start()
	both.work()

	mend := p.interrupt()
	defer mend()
	time.Sleep(p.Settle) // until the drivers are trying to connect again
	p.apart = true
	p.close()
}

func (p *pair[M, Req, Res]) neverOpened() { p.both() }

// severalRestored loses the connection twice, and looks at every way by which something reaches b.
func (p *pair[M, Req, Res]) severalRestored() {
	type way struct {
		what    string
		send    driver.Send
		receive driver.Receive
		h       *history[M]
		call    driver.Call // or this one
	}
	var ways []*way
	reads := func(what string, send driver.Send, ep driver.Endpoint) {
		ways = append(ways, &way{what: what, send: send, receive: p.subscriber(ep, driver.Reading{})})
	}
	if p.Topic.Name != "" {
		send, send2 := p.publisher(p.Topic), p.publisher(another(p.Topic))
		reads("the first subscription of a topic", send, p.Topic)
		reads("the second subscription of a topic", send, p.Topic)
		reads("the subscription of another topic", send2, another(p.Topic))
		if p.Pattern.Name != "" {
			reads("the subscription of a pattern", send, p.Pattern)
		}
	}
	if p.Procedure.Name != "" {
		serves := func(ep driver.Endpoint) {
			ways = append(ways, &way{what: fmt.Sprintf("the procedure %q", ep.Name), call: p.caller(ep)})
		}
		p.serve(p.Procedure, p.answer)
		serves(p.Procedure)
		if ep := another(p.Procedure); p.serveToo(ep, p.answer) {
			serves(ep)
		}
	}
	p.open()
	for _, w := range ways {
		if w.receive != nil {
			w.h = p.follow(w.receive)
		}
	}
	for _, when := range []string{"", ", after the connection was lost", ", after it was lost for the second time"} {
		if when != "" {
			mend := p.interrupt()
			time.Sleep(p.Settle)
			mend()
		}
		for _, w := range ways {
			if w.call == nil {
				w.h.forget()
				p.arrives(w.what+when, w.send, w.h)
			} else if !p.await(func() bool {
				ctx, cancel := p.within(p.aMoment())
				defer cancel()
				return asked(ctx, w.call, p.Request(0)) == nil
			}) {
				p.t.Fatalf("%s%s: no call is answered within %v", w.what, when, p.Patience)
			}
		}
	}
}

// startedApart starts one subscription before there is a connection, and one while it is lost.
func (p *pair[M, Req, Res]) startedApart() {
	send := p.publisher(p.Topic)
	first, second := p.subscriber(p.Topic, driver.Reading{}), p.subscriber(p.Topic, driver.Reading{})
	mend := p.interrupt()
	p.open()
	early := p.follow(first)
	time.Sleep(p.Settle)
	mend()
	const who = "a subscription that started before there was a connection"
	p.reaches(who, send, early)
	p.sendAll(send)
	p.hears(who, early, all())

	mend = p.interrupt()
	time.Sleep(p.Settle)
	later := p.follow(second)
	time.Sleep(p.Settle)
	mend()
	p.reaches("a subscription that started while the connection was lost", send, later)
	p.reaches("a subscription from before the connection was lost", send, early)
	p.settled(later, early)
	p.sendAll(send)
	p.hears("a subscription that started while the connection was lost", later, all())
	p.hears("a subscription from before the connection was lost", early, all())
}

// stoppedApart stops one subscription before the connection is lost, and one after that.
func (p *pair[M, Req, Res]) stoppedApart() {
	send := p.publisher(p.Topic)
	receives := []driver.Receive{
		p.subscriber(p.Topic, driver.Reading{}), p.subscriber(p.Topic, driver.Reading{}), p.subscriber(p.Topic, driver.Reading{}),
	}
	p.open()
	before, during := p.history(), p.history()
	stopBefore, stopDuring := p.receive(receives[0], before), p.receive(receives[1], during)
	stays := p.follow(receives[2])
	for _, h := range []*history[M]{before, during, stays} {
		p.reaches("one of several subscriptions", send, h)
	}
	p.must(p.returns("stop", stopBefore), "stop receiving")
	before.stopped.Store(true)
	mend := p.interrupt()
	time.Sleep(p.Settle)
	p.must(p.returns("stop", stopDuring), "stop receiving")
	during.stopped.Store(true)
	time.Sleep(p.Settle)
	mend()
	p.reaches("who has not stopped", send, stays)
	p.sendAll(send)
	time.Sleep(p.Settle)
	if what := before.cameLate(); what != "" {
		p.t.Fatalf("a subscription was stopped before the connection was lost, and its sink heard after that: %s", what)
	}
	if what := during.cameLate(); what != "" {
		p.t.Fatalf("a subscription was stopped while there was no connection, and its sink heard after that: %s", what)
	}
}

// program is one of the two, with something of each kind that waits for others, and with what says
// whether it can send.
type program struct {
	name  string
	send  driver.Send
	waits []waiter
}

type waiter struct {
	what string
	*trouble
	start func()
}

// programs has both of them read whatever there is, serve a procedure, and send.
func (p *pair[M, Req, Res]) programs() []*program {
	p.t.Helper()
	of := func(name string, serves driver.Endpoint) *program { // of b
		g := &program{name: name}
		p.theOtherWay(func() { g.send = p.publisher(p.Topic) })
		for _, reads := range []struct {
			what string
			driver.Endpoint
		}{{"a subscription", p.Topic}, {"the subscription of a retained topic", p.Retained}, {"the subscription of a pattern", p.Pattern}} {
			if reads.Name != "" {
				receive, r := p.subscriber(reads.Endpoint, driver.Reading{}), p.recorder()
				g.waits = append(g.waits, waiter{reads.what, &r.trouble, func() { p.startInto(receive, r) }})
			}
		}
		if serves.Name != "" {
			told := p.serveByHand(serves, p.reply)
			g.waits = append(g.waits, waiter{"the handler of a procedure", told, func() {}})
		}
		return g
	}
	other := p.Procedure
	if other.Name != "" {
		other = another(other)
	}
	programs := []*program{of("one program", p.Procedure)}
	p.theOtherWay(func() { programs = append(programs, of("the other program", other)) })
	return programs
}

// begin starts all of it, and has it hear that it works, which may have been otherwise on the way there.
func (p *pair[M, Req, Res]) begin(programs []*program) {
	p.t.Helper()
	for _, g := range programs {
		for _, w := range g.waits {
			w.start()
		}
	}
	for _, g := range programs {
		p.ready(g.send)
	}
	time.Sleep(p.Settle)
	for _, g := range programs {
		for _, w := range g.waits {
			w.Recover()
		}
	}
}

func (p *pair[M, Req, Res]) told() {
	programs := p.programs()
	p.open()
	p.begin(programs)
	p.areTold(programs, "the connection is lost", p.interrupt())
}

func (p *pair[M, Req, Res]) toldFromTheStart() {
	programs := p.programs()
	mend := p.interrupt()
	p.open()
	for _, g := range programs {
		for _, w := range g.waits {
			w.start()
		}
	}
	p.areTold(programs, "there has not been a connection yet", mend)
}

// areTold sees that everything in a program that cannot send for want of a connection is told of that,
// and of the end of it.
func (p *pair[M, Req, Res]) areTold(programs []*program, when string, mend func()) {
	p.t.Helper()
	time.Sleep(p.Settle) // until the drivers know
	knows := false
	for _, g := range programs {
		ctx, cancel := p.within(p.Settle)
		err := p.returns("Send", func() error { return g.send(ctx, p.Message(0)) })
		waited := ctx.Err() != nil
		cancel()
		if waited || !errors.Is(err, driver.ErrNotSent) {
			continue // it does not know, or it does not say
		}
		knows = true
		for _, w := range g.waits {
			told := p.await(w.failing)
			time.Sleep(p.Settle) // for one who says at once that all is well
			if !told || !w.failing() {
				mend()
				p.t.Fatalf("%s, as %s knows: Send says %q. But %s in it is not told so, or is told that all is well", when, g.name, err, w.what)
			}
		}
	}
	mend()
	if !knows {
		p.t.Skipf("Send does not say that there is no connection")
	}
	for _, g := range programs {
		for _, w := range g.waits {
			if !p.await(func() bool { return !w.failing() }) {
				p.t.Fatalf("%s, and there is one now. %s in %s has been told the first, and not the second within %v", when, w.what, g.name, p.Patience)
			}
		}
	}
}

// sendSays sends in a program that has been told that there is no connection.
func (p *pair[M, Req, Res]) sendSays() {
	programs := p.programs()
	p.open()
	p.begin(programs)
	mend := p.interrupt()
	defer mend()
	time.Sleep(p.Settle)
	for _, g := range programs {
		if !g.waits[0].failing() {
			continue
		}
		ctx, cancel := p.within(p.Settle)
		err := p.returns("Send", func() error { return g.send(ctx, p.Message(1)) })
		cancel()
		if err == nil {
			p.t.Fatalf("%s has been told that there is no connection, and Send says nothing of a message that nobody gets", g.name)
		}
	}
}

// servesOnceSaid makes a request as soon as the handler has heard that the connection is back.
func (p *pair[M, Req, Res]) servesOnceSaid() {
	call := p.caller(p.Procedure)
	handled := p.serveAndCount(p.Procedure, nil)
	p.open()
	p.connectProcedure(call)
	p.serving.Recover()
	mend := p.interrupt()
	time.Sleep(p.Settle)
	told := p.serving.failing()
	mend()
	if !told {
		p.t.Skipf("the driver does not say that the connection is lost")
	}
	if !p.await(func() bool { return !p.serving.failing() }) {
		p.t.Fatalf("the connection is back, and the handler of a procedure has not been told so within %v", p.Patience)
	}
	handled.forget()
	var err error
	p.await(func() bool { // whoever calls may not have a connection again yet, and says so then
		err = p.returns("the call", func() error {
			ctx, cancel := p.within(p.Patience / 2)
			defer cancel()
			return asked(ctx, call, p.Request(1))
		})
		return !errors.Is(err, driver.ErrNotSent)
	})
	if err != nil {
		p.t.Fatalf("the handler has been told that requests arrive again, and one that was made after that was handled %d times: the call returned %v", handled.of(1), err)
	}
}

// turns loses the connection while a message is being delivered.
func (p *pair[M, Req, Res]) turns() {
	send := p.publisher(p.Topic)
	receive := p.subscriber(p.Topic, driver.Reading{})
	p.open()
	h := p.follow(receive)
	p.reaches("the topic", send, h)
	block := newGate()
	defer block.open()
	within := block.wait
	h.within.Store(&within)
	sending := p.inBackground(func(ctx context.Context) error { return send(ctx, p.Message(1)) })
	defer func() { _ = p.giveUp(sending) }()
	p.reached(block, "no message arrived", &trouble{})
	cut := make(chan func(), 1)
	go func() { cut <- p.interrupt() }() // which may have to wait for the message
	time.Sleep(2 * p.Settle)
	block.open()
	mend := <-cut
	time.Sleep(p.Settle)
	mend()
	time.Sleep(p.Settle)
	if what := h.cameWithin(); what != "" {
		p.t.Fatalf("a message was being delivered, and the sink was called meanwhile, by another goroutine, with: %s", what)
	}
}

// endsSoon has nothing but a context to wait for.
func (p *pair[M, Req, Res]) endsSoon() {
	const apart = "there is no connection"
	both := p.both()
	mend := p.interrupt()
	for _, d := range []driver.Driver{p.b, p.a} {
		p.ends(apart, "Open", d.Open)
	}
	mend()
	both.start()
	both.work()
	both.r.Recover()

	mend = p.interrupt()
	defer func() { mend() }()
	time.Sleep(p.Settle)
	if both.send != nil {
		p.ends(apart, "Send", func(ctx context.Context) error { return both.send(ctx, p.Message(1)) })
	}
	if both.call != nil {
		p.ends(apart, "a call", func(ctx context.Context) error { return asked(ctx, both.call, p.Request(1)) })
	}
	knows := both.r.failing()
	if knows && both.call != nil { // so nothing has left
		p.ends(apart, "a call that is to go on once it has left", func(asker context.Context) error {
			_, err := p.askThrough(asker, both.call, p.Request(1))
			return err
		})
	}
	p.ends(apart, "stop", func(context.Context) error { p.stopAll(); return nil })
	if knows { // or it may take it that something has yet to leave
		p.answered()
		p.ends("the driver has said that there is no connection", "Close", func(context.Context) error { return p.leave(&p.b) })
	}
}

func (p *pair[M, Req, Res]) sendsCut() {
	send := p.publisher(p.Topic)
	receive := p.subscriber(p.Topic, driver.Reading{})
	p.open()
	h := p.follow(receive)
	p.cutAnywhere("a message was sent", underway{
		one:     p.oneSend(send, h),
		do:      sends(send, p.Message),
		arrived: func() { p.allThere(send, h) },
		forget:  h.forget,
		here:    func(i int) bool { return slices.Contains(h.messages(), i) },
	})
}

func (p *pair[M, Req, Res]) callsCut() {
	call := p.caller(p.Procedure)
	handled := p.serveAndCount(p.Procedure, nil)
	p.open()
	p.connectProcedure(call)
	one := p.oneCall(call)
	p.cutAnywhere("a call was made", underway{
		one:     one,
		do:      asks(call, p.Request),
		arrived: func() { p.connectProcedure(call); time.Sleep(p.Settle + 2*one) },
		forget:  handled.forget,
		here:    func(i int) bool { return handled.of(i) > 0 },
	})
}

// underway is what cutAnywhere has to know of messages, or requests.
type underway struct {
	one     time.Duration                          // about how long one takes
	do      func(ctx context.Context, i int) error // the i-th
	arrived func()                                 // returns once those from before have arrived, or never will
	forget  func()                                 // has here begin anew
	here    func(i int) bool                       // whether the i-th has arrived
}

// cutAnywhere loses the connection while a number of them are under way, somewhat later each time.
func (p *pair[M, Req, Res]) cutAnywhere(what string, w underway) {
	p.t.Helper()
	const rounds = 5
	for round := range rounds {
		w.arrived()
		w.forget()
		var errs [numbered]error
		doing := p.inBackground(func(ctx context.Context) error {
			for i := range errs {
				errs[i] = w.do(ctx, i+1)
			}
			return nil
		})
		time.Sleep(w.one * numbered * time.Duration(2*round+1) / (2*rounds + 1))
		mend := p.interrupt()
		time.Sleep(p.Settle)
		_ = p.giveUp(doing)
		mend()
		w.arrived()
		for i, err := range errs {
			if errors.Is(err, driver.ErrNotSent) && w.here(i+1) {
				p.t.Fatalf("%s as the connection was lost, whoever did that heard %q, and it arrived", what, err)
			}
		}
	}
}

// othersGoOn has two Sends wait for the connection, if they do, and gives up one of them.
func (p *pair[M, Req, Res]) othersGoOn() {
	send := p.publisher(p.Topic)
	receive := p.subscriber(p.Topic, driver.Reading{})
	p.open()
	p.reaches("the topic", send, p.follow(receive))
	mend := p.interrupt()
	mended := sync.OnceFunc(mend)
	defer mended()
	time.Sleep(p.Settle)
	one := func(i int) *pending {
		return p.inBackground(func(ctx context.Context) error { return send(ctx, p.Message(i)) })
	}
	first, second := one(1), one(2)
	time.Sleep(p.Settle)
	waits := second.waits()
	_ = p.giveUp(first)
	time.Sleep(p.Settle)
	if waits && !second.waits() {
		p.t.Fatalf("two Sends waited for the connection, and one was given up. The other, which nobody had given up, returned %v", second.err)
	}
	mended()
	_ = p.returns("Send", func() error { <-second.done; return nil })
}
