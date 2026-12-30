package drivertest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/heojeongbo/threepio/driver"
)

func (p *pair[M, Req, Res]) answers() {
	call := p.caller(p.Procedure)
	served := p.serve(p.Procedure, p.answer)
	p.open()
	p.connectProcedure(call)
	p.answered()
	served.unsaid.Store(0) // some of those before may have been given up

	errs := make([]error, messages)
	got := make([]driver.Message, messages)
	var wg sync.WaitGroup
	for i := range messages {
		wg.Go(func() { got[i], errs[i] = p.ask(call, p.Request(i+1)) })
	}
	p.must(p.returns("one of several calls", func() error {
		wg.Wait()
		return errors.Join(errs...)
	}), "call")
	// Only now, since an answer is the caller's and does not change with the next one.
	for i, m := range got {
		p.isAnswer(fmt.Sprint("call ", i), m, p.Request(i+1))
	}
	p.arrivedAs(&served.name, p.Procedure.Name)
	p.answered()
	if n := served.unsaid.Load(); n > 0 {
		p.t.Fatalf("every call was answered, and %d times Answer said that the answer did not get out%s", n, p.serving.why())
	}
}

// nobody calls a procedure that b does not serve, although it serves another one.
func (p *pair[M, Req, Res]) nobody() {
	served, call := p.caller(p.Procedure), p.caller(another(p.Procedure))
	p.serve(p.Procedure, p.answer)
	p.open()
	p.connectProcedure(served) // or a driver can say that there is no connection yet

	ctx, cancel := p.within(p.Settle)
	defer cancel()
	err := p.returns("the call", func() error { return asked(ctx, call, p.Request(1)) })
	switch {
	case ended(ctx, err):
	case !errors.Is(err, driver.ErrNotSent):
		p.t.Fatalf("it returned %v, which wraps neither driver.ErrNotSent nor the error of its context", err)
	case !errors.Is(err, driver.ErrUnserved):
		p.t.Fatalf("it returned %v, which does not wrap driver.ErrUnserved as well", err)
	}
}

// notKept makes request 1 before anybody serves it. A queue in between would have
// it carried out whenever somebody does.
func (p *pair[M, Req, Res]) notKept() {
	call := p.caller(p.Procedure)
	var early atomic.Bool
	p.serve(p.Procedure, func(req *Req) (*Res, error) {
		if p.Equal(req, p.Request(1)) {
			early.Store(true)
		}
		return p.Response(req), nil
	})
	p.openOne(p.a)
	first := p.background(call, p.Request(1))
	p.sent(first)
	p.openOne(p.b)

	p.connectProcedure(call)
	time.Sleep(p.Settle)
	_ = p.giveUp(first)
	if early.Load() {
		p.t.Fatalf("a request from before there was anybody to take it was handled")
	}
}

func (p *pair[M, Req, Res]) givenUp() {
	call := p.caller(p.Procedure)
	block := newGate()
	defer block.open()
	p.serve(p.Procedure, func(req *Req) (*Res, error) {
		if p.Equal(req, p.Request(1)) {
			block.wait()
		}
		return p.Response(req), nil
	})
	p.open()
	p.connectProcedure(call)

	first := p.background(call, p.Request(1))
	p.reached(block, "the request did not reach the handler", &p.serving)
	switch err := p.giveUp(first); {
	case errors.Is(err, errAnother):
		p.t.Fatalf("it returned %q, in which is why it was given up, as context.Cause says. A driver wraps the error of the context, which says that it was", err)
	case !errors.Is(err, context.Canceled) || errors.Is(err, driver.ErrNotSent):
		p.t.Fatalf("the handler has the request, and it returned %v, which is not the error of its context alone", err)
	}

	// The answer nobody waited for is not that of whoever asks next.
	block.open()
	p.gets(call, p.Request(2))
}

// givenUpLate gives up many calls at once while their answers come in, somewhat later each
// time. Whether one still gets its answer is left to chance. But whoever hands an answer over
// is not to wait for one who has gone.
func (p *pair[M, Req, Res]) givenUpLate() {
	call := p.caller(p.Procedure)
	p.serve(p.Procedure, p.answer)
	p.open()
	p.connectProcedure(call)

	// ask makes many calls at once, and gives up the others when enough of them are answered.
	ask := func(calls, enough int) (took time.Duration) {
		begun := time.Now()
		ctx, cancel := p.within(p.aMoment())
		defer cancel()
		var answered atomic.Int32
		var calling sync.WaitGroup
		for i := range calls {
			calling.Go(func() {
				if asked(ctx, call, p.Request(i%messages+1)) == nil && int(answered.Add(1)) == enough {
					cancel()
				}
			})
		}
		_ = p.returns("one of several calls", func() error { calling.Wait(); return nil })
		p.gets(call, p.Request(1))
		return time.Since(begun)
	}
	one := ask(1, 1)
	calls := 2 // or as many as make little difference to the transport
	for calls < 5*messages && ask(2*calls, 2*calls) < max(2*one, p.Patience/50) {
		calls *= 2
	}
	for round, begun := 0, time.Now(); round < messages && time.Since(begun) < p.Patience; round++ {
		ask(calls, 1+round*calls/messages)
	}
}

func (p *pair[M, Req, Res]) unasked() {
	call := p.caller(p.Procedure)
	var handled atomic.Int32
	p.serve(p.Procedure, func(req *Req) (*Res, error) {
		if !p.Equal(req, p.Request(0)) {
			handled.Add(1)
		}
		return p.Response(req), nil
	})
	p.open()
	p.connectProcedure(call)

	p.tooLate("the call", func(ctx context.Context, i int) error { return asked(ctx, call, p.Request(i)) })
	time.Sleep(p.Settle)
	if n := handled.Load(); n > 0 {
		p.t.Fatalf("%d requests were handled that had been given up before they left", n)
	}
	p.gets(call, p.Request(1)) // which it does not hold up
}

// unanswered has the handler give up each answer before it leaves, as the package does
// with one that takes too long to encode while a node closes.
func (p *pair[M, Req, Res]) unanswered() {
	call := p.caller(p.Procedure)
	served := p.serve(p.Procedure, p.answer)
	p.open()
	p.connectProcedure(call)

	served.tooLate.Store(true)
	calls := make([]*pending, messages)
	for i := range calls {
		calls[i] = p.background(call, p.Request(i+1))
		defer calls[i].cancel()
	}
	if !p.await(func() bool { return served.gaveUp.Load() >= messages }) {
		p.t.Fatalf("%d of %d answers were given up, and returned within %v", served.gaveUp.Load(), messages, p.Patience)
	}
	if n := served.taken.Load(); n > 0 {
		p.t.Fatalf("%d answers were given up before they left, and Answer did not say so", n)
	}
	time.Sleep(p.Settle)
	arrived := 0
	for _, c := range calls {
		if p.giveUp(c) == nil {
			arrived++
		}
	}
	if arrived > 0 {
		p.t.Fatalf("%d answers arrived that had been given up before they left", arrived)
	}
	served.tooLate.Store(false)
	p.gets(call, p.Request(1)) // which it does not hold up
}

func (p *pair[M, Req, Res]) refusal() {
	call := p.caller(p.Procedure)
	var refuse atomic.Bool
	p.serve(p.Procedure, func(req *Req) (*Res, error) {
		if refuse.Load() {
			return nil, errAnother
		}
		return p.Response(req), nil
	})
	p.open()
	p.connectProcedure(call)

	refuse.Store(true)
	ctx, cancel := p.within(p.aMoment()) // or it may not even have left by then
	defer cancel()
	err := p.returns("the call", func() error { return asked(ctx, call, p.Request(1)) })
	if !errors.Is(err, driver.ErrRefused) && !ended(ctx, err) || errors.Is(err, driver.ErrNotSent) {
		p.t.Fatalf("it returned %v, which is neither driver.ErrRefused nor the error of its context alone", err)
	}
}

func (p *pair[M, Req, Res]) slowHandler() {
	call := p.caller(p.Procedure)
	block := newGate()
	defer block.open()
	p.serve(p.Procedure, func(req *Req) (*Res, error) {
		if p.Equal(req, p.Request(1)) {
			block.wait()
		}
		return p.Response(req), nil
	})
	var send driver.Send
	var receive driver.Receive
	if p.Topic.Name != "" {
		send = p.publisher(p.Topic)
		receive = p.subscriber(p.Topic, driver.Reading{})
	}
	p.open()
	p.connectProcedure(call)

	first := p.background(call, p.Request(1))
	defer func() { _ = p.giveUp(first) }()
	p.reached(block, "the request did not reach the handler", &p.serving)
	p.gets(call, p.Request(2))

	if p.Topic.Name != "" {
		r := p.start(receive)
		p.connect(send, r)
		p.expect(r, p.sendAll(send))
	}
}

// sameName has a topic with the name of the procedure. A program that takes a message for a
// request does what nobody has asked for.
//
// It counts what arrives and does not look at it, for either can be decoded as the other, or
// as nothing at all.
func (p *pair[M, Req, Res]) sameName() {
	topic := p.Topic
	topic.Name = p.Procedure.Name
	send, receive := p.publisher(topic), p.subscriber(topic, driver.Reading{})
	served := p.serve(p.Procedure, p.answer)
	ask := p.caller(p.Procedure)
	var calls atomic.Int32
	call := func(ctx context.Context, req any) (driver.Message, error) {
		calls.Add(1)
		return ask(ctx, req)
	}
	p.open()
	r := p.start(receive)
	p.connectProcedure(call)
	time.Sleep(p.Settle)
	if n := served.handled.Load(); n > calls.Load() {
		p.t.Fatalf("%d calls were made, and %d requests handled, when nothing else had been sent", calls.Load(), n)
	}
	p.connect(send, r)

	p.expect(r, p.sendAll(send))
	if n := served.handled.Load(); n > calls.Load() { // however late one of those is
		p.t.Fatalf("%d calls were made, and %d requests handled: messages of a topic with the name of the procedure were taken for requests", calls.Load(), n)
	}

	before := r.delivered.Load() // which is all that was sent, since the last one has arrived
	p.gets(call, p.Request(1))
	time.Sleep(p.Settle)
	if r.delivered.Load() > before {
		p.t.Fatalf("a request was delivered as a message of a topic with the name of the procedure")
	}
}

// lastAnswers closes the server as soon as it has answered.
func (p *pair[M, Req, Res]) lastAnswers() {
	call := p.caller(p.Procedure)
	block := newGate()
	defer block.open()
	var arrived atomic.Int32
	p.serve(p.Procedure, func(req *Req) (*Res, error) {
		if !p.Equal(req, p.Request(0)) {
			arrived.Add(1)
			block.wait()
		}
		return p.Response(req), nil
	})
	p.open()
	p.connectProcedure(call)

	called := make(chan error, messages)
	for i := range messages {
		go func() {
			_, err := p.ask(call, p.Request(i+1))
			called <- err
		}()
	}
	if !p.await(func() bool { return arrived.Load() >= messages }) {
		p.t.Fatalf("%d of %d requests reached the handler within %v", arrived.Load(), messages, p.Patience)
	}
	block.open()
	p.answered()
	p.must(p.leave(&p.b), "close")
	for range messages {
		p.must(p.returns("a call", func() error { return <-called }), "a call that was answered before the driver closed")
	}
}

// once has each request handled, and looks how often it was.
func (p *pair[M, Req, Res]) once() {
	call := p.caller(p.Procedure)
	handled := p.serveAndCount(p.Procedure, nil)
	p.open()
	p.connectProcedure(call)
	p.asksOnce(call, handled, "")
	if p.Interrupt != nil { // after which a client library may subscribe again, and the driver too
		mend := p.interrupt()
		time.Sleep(p.Settle) // until the drivers know
		mend()
		p.connectProcedure(call)
		p.asksOnce(call, handled, " after the connection had been lost once")
	}
}

func (p *pair[M, Req, Res]) onceLater() {
	call := p.caller(p.Procedure)
	handled := p.serveAndCount(p.Procedure, nil)
	mend := p.interrupt()
	p.open()
	time.Sleep(p.Settle)
	mend()
	p.connectProcedure(call)
	p.asksOnce(call, handled, " by a program that had started without a connection")
}

func (p *pair[M, Req, Res]) asksOnce(call driver.Call, handled *tally, when string) {
	p.t.Helper()
	time.Sleep(p.Settle) // for those of connectProcedure
	handled.forget()
	for i := range messages {
		p.gets(call, p.Request(i+1))
	}
	time.Sleep(p.Settle)
	for i := range messages {
		if n := handled.of(i + 1); n != 1 {
			p.t.Fatalf("a request was made once, and handled %d times%s", n, when)
		}
	}
	for range 3 { // somebody asks for the same thing three times more
		p.gets(call, p.Request(1))
	}
	time.Sleep(p.Settle)
	if n := handled.of(1); n != 4 {
		p.t.Fatalf("the same request was made 4 times, and handled %d times%s", n, when)
	}
}

// notAgain has an answer take longer than a client library may be content with.
func (p *pair[M, Req, Res]) notAgain() {
	call := p.caller(p.Procedure)
	block := newGate()
	defer block.open()
	handled := p.serveAndCount(p.Procedure, func(i int) {
		if i == 1 {
			block.wait()
		}
	})
	p.open()
	p.connectProcedure(call)

	first := p.background(call, p.Request(1))
	defer func() { _ = p.giveUp(first) }()
	p.reached(block, "the request did not reach the handler", &p.serving)
	long := p.Patience / 3
	time.Sleep(long)
	block.open()
	time.Sleep(p.Settle)
	if n := handled.of(1); n != 1 {
		p.t.Fatalf("a request that took %v was made once, and handled %d times", long, n)
	}
}

// deadline is givenUp for a call that ends by itself, as every call of package threepio does.
func (p *pair[M, Req, Res]) deadline() {
	call := p.caller(p.Procedure)
	var block atomic.Pointer[gate]
	p.serveAndCount(p.Procedure, func(i int) {
		if i == 1 {
			block.Load().wait()
		}
	})
	p.open()
	p.connectProcedure(call)

	for d := p.Settle; ; d *= 2 { // it may not have got there by then
		b := newGate()
		block.Store(b)
		ctx, cancel := p.within(d)
		begun := time.Now()
		err := p.returns("the call", func() error { return asked(ctx, call, p.Request(1)) })
		late := time.Since(begun) - d
		cancel()
		b.open()
		if late > p.aMoment() {
			p.t.Fatalf("a call had %v, and returned %v after that", d, late.Round(time.Millisecond))
		}
		select {
		case <-b.reached:
			if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, driver.ErrNotSent) {
				p.t.Fatalf("the handler has the request, and the deadline of the call has passed: it returned %q, which is not the error of its context alone", err)
			}
			return
		default:
		}
		if d > p.Patience/4 {
			p.t.Fatalf("the request did not reach the handler within %v%s", d, p.serving.why())
		}
	}
}

// cutShort calls f for each number, and gives it up somewhat later each time: the first at once, and the
// last when it has long been done. one is about how long f takes.
func (p *pair[M, Req, Res]) cutShort(what string, one time.Duration, f func(ctx context.Context, i int) error) (errs map[int]error) {
	p.t.Helper()
	errs = map[int]error{}
	for i := range numbered {
		ctx, cancel := context.WithCancel(p.t.Context())
		timer := time.AfterFunc(2*one*time.Duration(i)/numbered, cancel)
		errs[i+1] = p.returns(what, func() error { return f(ctx, i+1) })
		timer.Stop()
		cancel()
	}
	return errs
}

func (p *pair[M, Req, Res]) callsCutShort() {
	call := p.caller(p.Procedure)
	handled := p.serveAndCount(p.Procedure, nil)
	p.open()
	p.connectProcedure(call)
	one := p.oneCall(call)
	for range 5 {
		time.Sleep(p.Settle + 2*one) // for those that are still on their way
		handled.forget()
		errs := p.cutShort("a call", one, asks(call, p.Request))
		time.Sleep(p.Settle + 2*one)
		for i, err := range errs {
			if errors.Is(err, driver.ErrNotSent) && handled.of(i) > 0 {
				p.t.Fatalf("a call was given up and said %q, and its request was handled", err)
			}
		}
	}
	p.gets(call, p.Request(1)) // which they do not hold up
}

// seenThrough has whoever asks go once the request is being handled, although they want to know what
// becomes of it.
func (p *pair[M, Req, Res]) seenThrough() {
	call := p.caller(p.Procedure)
	block := newGate()
	defer block.open()
	p.serveAndCount(p.Procedure, func(i int) {
		if i == 1 {
			block.wait()
		}
	})
	p.open()
	p.connectProcedure(call)

	asker, goes := context.WithCancel(p.t.Context())
	defer goes()
	came := make(chan got, 1)
	go func() {
		m, err := p.askThrough(asker, call, p.Request(1))
		came <- got{m, err}
	}()
	p.reached(block, "the request did not reach the handler", &p.serving)
	goes()
	time.Sleep(p.Settle)
	block.open()
	var g got
	if err := p.returns("the call", func() error { g = <-came; return g.err }); err != nil {
		p.t.Fatalf("whoever asked has gone after the request had left, and wanted to know what became of it: the call returned %v and not the answer, so the driver does not say with driver.Leaving that a request leaves", err)
	}
	p.isAnswer("a call whose request had left before whoever asked went", g.m, p.Request(1))
}

// seenThroughCutShort is callsCutShort for those who want to know what becomes of what has left.
func (p *pair[M, Req, Res]) seenThroughCutShort() {
	call := p.caller(p.Procedure)
	handled := p.serveAndCount(p.Procedure, nil)
	p.open()
	p.connectProcedure(call)
	one := p.oneCall(call)
	for range 5 {
		time.Sleep(p.Settle + 2*one)
		handled.forget()
		errs := p.cutShort("a call", one, func(asker context.Context, i int) error {
			_, err := p.askThrough(asker, call, p.Request(i))
			return err
		})
		time.Sleep(p.Settle + 2*one)
		for i, err := range errs {
			switch {
			case err != nil && !errors.Is(err, driver.ErrNotSent):
				p.t.Fatalf("whoever asked went at some moment, and wanted to know what became of what had left: the call returned %v, which is neither an answer nor wraps driver.ErrNotSent", err)
			case err != nil && handled.of(i) > 0:
				p.t.Fatalf("whoever asked went at some moment, the call said %q, and its request was handled", err)
			}
		}
	}
}

// asks returns what makes the i-th request.
func asks[Req any](call driver.Call, request func(i int) *Req) func(ctx context.Context, i int) error {
	return func(ctx context.Context, i int) error { return asked(ctx, call, request(i)) }
}

// oneCall returns how long a call takes.
func (p *pair[M, Req, Res]) oneCall(call driver.Call) time.Duration {
	p.t.Helper()
	begun := time.Now()
	for i := range messages {
		p.gets(call, p.Request(i+1))
	}
	return time.Since(begun) / messages
}

// twoProcedures has as many requests to each of two procedures be handled at once. The second one answers
// the i-th with what is right for another, so that nobody takes one for the other.
func (p *pair[M, Req, Res]) twoProcedures() {
	other := func(i int) *Req { return p.Request((messages + 1 - i) % (messages + 1)) }
	first, second := p.caller(p.Procedure), p.caller(another(p.Procedure))
	block := newGate()
	defer block.open()
	var arrived atomic.Int32
	hold := func(i int) {
		if i > 0 {
			arrived.Add(1)
			block.wait()
		}
	}
	p.serveAndCount(p.Procedure, hold)
	if !p.serveToo(another(p.Procedure), func(req *Req) (*Res, error) {
		i := which(req, p.Request, p.Equal)
		hold(i)
		return p.Response(other(i)), nil
	}) {
		p.t.Skipf("the driver has one program serve %q, and the other one %q", p.Procedure.Name, another(p.Procedure).Name)
	}
	p.open()
	p.connectProcedure(first)
	p.connectProcedure(second)

	got, done := p.askAll(first, 1, messages)
	got2, done2 := p.askAll(second, 1, messages)
	p.arrive(&arrived, 2*messages)
	block.open()
	p.must(p.returns("one of several calls", func() error { done(); done2(); return nil }), "call")
	for i := range messages {
		p.must(errors.Join(got[i].err, got2[i].err), "one of several calls")
		p.isAnswer("a call of the first procedure", got[i].m, p.Request(i+1))
		p.isAnswer("a call of the second procedure", got2[i].m, other(i+1))
	}
}

// arrive waits until as many requests are being handled at once as were made, of which n is the count.
func (p *pair[M, Req, Res]) arrive(n *atomic.Int32, made int32) {
	p.t.Helper()
	if !p.await(func() bool { return n.Load() >= made }) {
		p.t.Fatalf("%d of %d requests have reached a handler within %v, and none is answered before all have", n.Load(), made, p.Patience)
	}
}

// got is what a call came to.
type got struct {
	m   driver.Message
	err error
}

// askAll makes the calls from to to, all at once. done waits for them.
func (p *pair[M, Req, Res]) askAll(call driver.Call, from, to int) (gots []got, done func()) {
	gots = make([]got, to-from+1)
	var calls sync.WaitGroup
	for i := range gots {
		calls.Go(func() { gots[i].m, gots[i].err = p.ask(call, p.Request(from+i)) })
	}
	return gots, calls.Wait
}

// own checks that who has got the answers to the requests from from on.
func (p *pair[M, Req, Res]) own(who string, gots []got, from int) {
	p.t.Helper()
	for i, g := range gots {
		p.must(g.err, who)
		p.isAnswer(who, g.m, p.Request(from+i))
	}
}

// company holds up requests until so many are being handled, or a while has passed.
type company struct {
	mu   sync.Mutex
	left int
	all  chan struct{}
}

func (c *company) expect(n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.left, c.all = n, make(chan struct{})
}

func (c *company) wait(longest time.Duration) {
	c.mu.Lock()
	all := c.all
	if c.left--; c.left == 0 {
		close(all)
	}
	c.mu.Unlock()
	select {
	case <-all:
	case <-time.After(longest):
	}
}

// twoCallers has a and b call at once, and none of their requests is answered before all of them are
// there. b calls a procedure of a and, where a program can, the one that it serves itself.
func (p *pair[M, Req, Res]) twoCallers() {
	const each = 8 // so that all of them are no more than most drivers take at a time
	var waits company
	waits.expect(-1)
	hold := func(i int) {
		if i > 0 {
			waits.wait(p.aMoment())
		}
	}
	call := p.caller(p.Procedure)
	p.serveAndCount(p.Procedure, hold)
	var other, own driver.Call
	p.theOtherWay(func() {
		other, own = p.caller(another(p.Procedure)), p.caller(p.Procedure)
		p.serveAndCount(another(p.Procedure), hold)
	})
	p.open()
	p.connectProcedure(call)
	p.connectProcedure(other)
	ctx, cancel := p.within(p.aMoment())
	itself := asked(ctx, own, p.Request(0)) == nil
	cancel()
	time.Sleep(p.Settle)

	for range 3 {
		n := 2 * each
		if itself {
			n += each
		}
		waits.expect(n)
		mine, done := p.askAll(call, 1, each)
		theirs, done2 := p.askAll(other, 1+each, 2*each)
		self, done3 := []got(nil), func() {}
		if itself {
			self, done3 = p.askAll(own, 1+each, 2*each)
		}
		p.must(p.returns("one of several calls", func() error { done(); done2(); done3(); return nil }), "call")
		p.own("a call, while the other program called as well,", mine, 1)
		p.own("a call of the other program", theirs, 1+each)
		p.own("a call of the program that serves", self, 1+each)
	}
}

// twoServers has both programs serve one procedure, where the transport has a way to do that. Then one of
// them closes.
func (p *pair[M, Req, Res]) twoServers() {
	call := p.caller(p.Procedure)
	there := p.serveAndCount(p.Procedure, nil)
	var here tally
	if err := driver.DeclareServer(p.a, p.Procedure, &servant[Req, Res]{trouble: &p.serving, handling: &p.handling, f: func(req *Req) (*Res, error) {
		here.add(which(req, p.Request, p.Equal))
		return p.Response(req), nil
	}}); err != nil {
		p.t.Skipf("the driver has one program serve a procedure: %v", err)
	}
	p.open()
	p.connectProcedure(call)
	time.Sleep(p.Settle)
	there.forget()
	here.forget()
	for i := range messages {
		p.gets(call, p.Request(i+1))
	}
	time.Sleep(p.Settle)
	self := 0
	for i := range messages {
		if n := max(there.of(i+1), here.of(i+1)); n > 1 {
			p.t.Fatalf("two programs serve a procedure, and one of them handled a request %d times", n)
		}
		self += here.of(i + 1)
	}
	if self == 0 {
		return // no program can call what it serves itself, so there is nobody once the other has closed
	}
	p.must(p.leave(&p.b), "close")
	time.Sleep(p.Settle) // until everybody knows
	gots, done := p.askAll(call, 1, messages)
	p.must(p.returns("one of several calls", func() error { done(); return nil }), "call")
	p.own("a call, once one of two programs that serve the procedure has closed,", gots, 1)
}

// oldAnswers has requests be handled as the connection is lost, whose answers are given once it is back
// and others wait for theirs.
func (p *pair[M, Req, Res]) oldAnswers() {
	const old, now = 5, 15 // 1 to old, and old+1 to now
	call := p.caller(p.Procedure)
	before, after := newGate(), newGate()
	defer before.open()
	defer after.open()
	var arrived atomic.Int32
	p.serveAndCount(p.Procedure, func(i int) {
		switch {
		case i == 0:
			return
		case i <= old:
			arrived.Add(1)
			before.wait()
		default:
			arrived.Add(1)
			after.wait()
		}
	})
	p.open()
	p.connectProcedure(call)
	first := make([]*pending, old)
	for i := range first {
		first[i] = p.background(call, p.Request(1+i))
	}
	p.arrive(&arrived, old)
	mend := p.interrupt()
	time.Sleep(p.Settle)
	for _, c := range first {
		_ = p.giveUp(c)
	}
	mend()
	p.connectProcedure(call)
	gots, done := p.askAll(call, old+1, now)
	p.arrive(&arrived, now)
	before.open()
	time.Sleep(p.Settle)
	after.open()
	p.must(p.returns("one of several calls", func() error { done(); return nil }), "call")
	p.own("a call, while answers to those from before the connection was lost were on their way,", gots, old+1)
}

// withinHandler has b send and call while it handles a request.
func (p *pair[M, Req, Res]) withinHandler() {
	call := p.caller(p.Procedure)
	var reply driver.Send
	var listen driver.Receive
	var callBack driver.Call
	p.theOtherWay(func() {
		reply, listen = p.publisher(p.Topic), p.subscriber(p.Topic, driver.Reading{})
		callBack = p.caller(another(p.Procedure))
		p.serve(another(p.Procedure), p.answer)
	})
	said := make(chan error, 1)
	p.serveAndCount(p.Procedure, func(i int) {
		if i != 1 {
			return
		}
		ctx, cancel := p.within(p.Patience / 4)
		defer cancel()
		said <- errors.Join(reply(ctx, p.Message(1)), asked(ctx, callBack, p.Request(2)))
	})
	p.open()
	r := p.start(listen)
	p.connect(reply, r)
	p.connectProcedure(callBack)
	p.connectProcedure(call)
	p.gets(call, p.Request(1))
	p.must(<-said, "what a program sends and calls while it handles a request")
	p.expect(r, []*M{p.Message(1)})
}

func (p *pair[M, Req, Res]) manyAtOnce() {
	const many = 5 * messages
	call := p.caller(p.Procedure)
	block := newGate()
	defer block.open()
	var arrived atomic.Int32
	p.serveAndCount(p.Procedure, func(i int) {
		if i > 1 {
			arrived.Add(1)
			block.wait()
		}
	})
	p.open()
	p.connectProcedure(call)
	calls := make([]*pending, many)
	for i := range calls {
		calls[i] = p.background(call, p.Request(2+i%(messages-1)))
		defer func() { _ = p.giveUp(calls[i]) }()
	}
	p.arrive(&arrived, many)
	p.gets(call, p.Request(1))
	block.open()
	for _, c := range calls {
		p.must(p.returns("a call", func() error { <-c.done; return c.err }), "one of many calls")
	}
}

// notRefused gives up a call while it is handled, and has the connection be lost while another one is.
func (p *pair[M, Req, Res]) notRefused() {
	call := p.caller(p.Procedure)
	var block atomic.Pointer[gate]
	p.serveAndCount(p.Procedure, func(i int) {
		if i == 1 {
			block.Load().wait()
		}
	})
	p.open()
	p.connectProcedure(call)
	during := func(what string, happens func(c *pending) error) {
		b := newGate()
		defer b.open()
		block.Store(b)
		c := p.background(call, p.Request(1))
		p.reached(b, "the request did not reach the handler", &p.serving)
		if err := happens(c); errors.Is(err, driver.ErrRefused) {
			p.t.Fatalf("%s while the request was handled, and the call returned %q: nobody has refused it", what, err)
		}
	}
	during("the caller gave up", p.giveUp)
	if p.Interrupt != nil {
		during("the connection was lost", func(c *pending) error {
			defer p.interrupt()()
			p.sent(c) // it may say so at once, or wait
			return p.giveUp(c)
		})
		p.connectProcedure(call) // or Close may have to say that the answer has yet to leave
	}
}

// requestStays decodes a request again when it has been handled for a while.
func (p *pair[M, Req, Res]) requestStays() {
	call := p.caller(p.Procedure)
	var changed atomic.Pointer[Req]
	p.serveByHand(p.Procedure, func(req *Req, m driver.Message, answer driver.Answer) {
		if !p.Equal(req, p.Request(0)) {
			time.Sleep(p.Settle)
			again := new(Req)
			if err := m.Decode(again); err != nil || !p.Equal(req, again) {
				changed.Store(again)
			}
		}
		p.reply(req, m, answer)
	})
	p.open()
	p.connectProcedure(call)
	gots, done := p.askAll(call, 1, messages)
	p.must(p.returns("one of several calls", func() error { done(); return nil }), "call")
	p.own("a call", gots, 1)
	if req := changed.Load(); req != nil {
		p.t.Fatalf("a request had become %+v while it was handled", req)
	}
}

// requestIsCallers changes each request as soon as Call has returned, into one that nobody makes.
func (p *pair[M, Req, Res]) requestIsCallers() {
	call := p.caller(p.Procedure)
	handled := p.serveAndCount(p.Procedure, nil)
	p.open()
	p.connectProcedure(call)
	one := p.oneCall(call)
	time.Sleep(p.Settle)
	handled.forget()
	for range 5 {
		p.cutShort("a call", one, func(ctx context.Context, i int) error {
			req := p.Request(i)
			err := asked(ctx, call, req)
			*req = *p.Request(messages)
			return err
		})
	}
	time.Sleep(p.Settle)
	if n := handled.of(messages) + handled.of(-1); n > 0 {
		p.t.Fatalf("%d requests were handled that nobody made: the caller had changed them after Call had returned", n)
	}
}

// answerPlane has both programs read a topic with the name of the procedure. sameName has looked at what
// becomes of a request, and this looks at the answer.
func (p *pair[M, Req, Res]) answerPlane() {
	topic := p.Topic
	topic.Name = p.Procedure.Name
	p.nothingBut("a topic with the name of the procedure", topic, topic)
}

// nothingBut has both programs read ep, which may be a pattern, and sees that no request and no answer
// arrives as one of its messages. topic is one that ep stands for.
func (p *pair[M, Req, Res]) nothingBut(what string, ep, topic driver.Endpoint) {
	call := p.caller(p.Procedure)
	p.serveAndCount(p.Procedure, nil)
	send, receive := p.publisher(topic), p.subscriber(ep, driver.Reading{})
	var reply driver.Send
	var listen driver.Receive
	p.theOtherWay(func() { reply, listen = p.publisher(topic), p.subscriber(ep, driver.Reading{}) })
	p.open()
	there, here := p.start(receive), p.start(listen)
	p.connect(send, there)
	p.connect(reply, here)
	p.connectProcedure(call)
	time.Sleep(p.Settle)
	// As in sameName, whatever arrives counts, and most of what is not a message looks like one that has
	// nothing set.
	delivered := func() int32 { return there.delivered.Load() + here.delivered.Load() }
	before := delivered()
	for i := range 3 {
		p.gets(call, p.Request(i+1))
	}
	time.Sleep(p.Settle)
	if n := delivered() - before; n > 0 {
		p.t.Fatalf("3 calls were made, and who reads %s received %d messages more", what, n)
	}
}

// answerSays answers a request once the connection is lost.
func (p *pair[M, Req, Res]) answerSays() {
	call := p.caller(p.Procedure)
	block := newGate()
	defer block.open()
	type outcome struct {
		err  error
		told bool // that there is no connection, before it answered
	}
	said := make(chan outcome, 1)
	var serving *trouble
	serving = p.serveByHand(p.Procedure, func(req *Req, m driver.Message, answer driver.Answer) {
		if !p.Equal(req, p.Request(1)) {
			p.reply(req, m, answer)
			return
		}
		block.wait()
		told := serving.failing()
		ctx, cancel := p.within(p.Settle)
		defer cancel()
		said <- outcome{answer(ctx, p.Response(req), nil), told}
	})
	p.open()
	p.connectProcedure(call)
	first := p.background(call, p.Request(1))
	defer func() { _ = p.giveUp(first) }()
	p.reached(block, "the request did not reach the handler", serving)
	mend := p.interrupt()
	time.Sleep(p.Settle) // until the driver knows
	block.open()
	var o outcome
	select {
	case o = <-said:
	case <-time.After(p.Settle + p.aMoment()):
		mend() // or it may wait for good
		p.t.Fatalf("there is no connection, and Answer has not returned %v after its context ended: a program that closes waits for it", p.aMoment())
	}
	time.Sleep(p.Settle)
	mend()
	if p.sent(first); o.told && o.err == nil && p.giveUp(first) != nil { // or it got there all the same
		p.t.Fatalf("the handler had been told that there is no connection, and Answer said nothing of an answer that nobody got")
	}
}

// noneAfterClose closes b while requests come in, which are refused by then.
func (p *pair[M, Req, Res]) noneAfterClose() {
	call := p.caller(p.Procedure)
	var closed atomic.Bool
	var late, came atomic.Int32
	p.serveByHand(p.Procedure, func(_ *Req, _ driver.Message, answer driver.Answer) {
		came.Add(1)
		if closed.Load() {
			late.Add(1)
		}
		_ = answer(context.Background(), nil, errAnother)
	})
	p.open()
	ctx, enough := context.WithCancel(p.t.Context())
	defer enough()
	var calling sync.WaitGroup
	for range 4 {
		calling.Go(func() {
			for ctx.Err() == nil {
				one, cancel := context.WithTimeout(ctx, p.Settle)
				_ = asked(one, call, p.Request(1))
				cancel()
				time.Sleep(p.Settle / 20)
			}
		})
	}
	p.await(func() bool { return came.Load() > messages })
	p.must(p.leave(&p.b), "close")
	closed.Store(true)
	time.Sleep(5 * p.Settle)
	enough()
	calling.Wait()
	if n := late.Load(); n > 0 {
		p.t.Fatalf("Close had returned, and %d requests were handed over after that", n)
	}
}
