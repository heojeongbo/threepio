package drivertest

import (
	"context"
	"errors"
	"fmt"
	"runtime/pprof"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/internal/leaving"
)

// pair is one check at work: a sends and calls, b receives and serves.
type pair[M, Req, Res any] struct {
	Suite[M, Req, Res]
	t     testing.TB
	a, b  driver.Driver // nil once closed
	apart bool          // there is no connection as they close, so something may be lost

	id       string          // the label of the check
	labelled context.Context // has it
	stops    []func() error
	serving  trouble      // of every procedure
	handling atomic.Int32 // requests that are not answered yet, of any
}

// theOtherWay declares with the two programs in each other's place.
func (p *pair[M, Req, Res]) theOtherWay(declare func()) {
	p.a, p.b = p.b, p.a
	declare()
	p.a, p.b = p.b, p.a
}

// tooLate calls f with a context that has ended, as one has that ends while a message is
// encoded or waits for its turn. It does so often, for a driver that leaves it to chance.
func (p *pair[M, Req, Res]) tooLate(what string, f func(ctx context.Context, i int) error) {
	p.t.Helper()
	ctx, cancel := context.WithCancel(p.t.Context())
	cancel()
	for i := range messages {
		if err := p.returns(what, func() error { return f(ctx, i+1) }); !errors.Is(err, driver.ErrNotSent) {
			p.t.Fatalf("%s was given up before anything left, and returned %v, which does not wrap driver.ErrNotSent", what, err)
		}
	}
}

func (p *pair[M, Req, Res]) unsupported(err error, op string, ep driver.Endpoint) {
	p.t.Helper()
	if !errors.Is(err, errors.ErrUnsupported) {
		p.t.Fatalf("%s %+v returned %v, not an error that wraps errors.ErrUnsupported", op, ep, err)
	}
}

// isAnswer checks that who has got the answer to req.
func (p *pair[M, Req, Res]) isAnswer(who string, m driver.Message, req *Req) {
	p.t.Helper()
	got, want := new(Res), p.Response(req)
	p.must(m.Decode(got), "decode the answer")
	if !p.Equal(got, want) {
		p.t.Fatalf("%s got %+v, not %+v", who, got, want)
	}
}

// both is a topic and a procedure, or whichever there is.
type both[M, Req, Res any] struct {
	*pair[M, Req, Res]
	send    driver.Send
	receive driver.Receive
	call    driver.Call
	serves  *servant[Req, Res]
	r       *recorder[M] // of the topic
}

func (p *pair[M, Req, Res]) both() *both[M, Req, Res] {
	p.t.Helper()
	b := &both[M, Req, Res]{pair: p, r: p.recorder()}
	if p.Topic.Name != "" {
		b.send, b.receive = p.publisher(p.Topic), p.subscriber(p.Topic, driver.Reading{})
	}
	if p.Procedure.Name != "" {
		b.call = p.caller(p.Procedure)
		b.serves = p.serve(p.Procedure, p.answer)
	}
	return b
}

// start starts to receive.
func (b *both[M, Req, Res]) start() {
	b.t.Helper()
	if b.receive != nil {
		b.startInto(b.receive, b.r)
	}
}

// work waits until all of it works.
func (b *both[M, Req, Res]) work() {
	b.t.Helper()
	if b.receive != nil {
		b.connect(b.send, b.r)
	}
	if b.call != nil {
		b.connectProcedure(b.call)
	}
}

// another is ep under a name that begins with its own.
func another(ep driver.Endpoint) driver.Endpoint {
	ep.Name += "2"
	return ep
}

// publisher declares ep to be sent on by a.
func (p *pair[M, Req, Res]) publisher(ep driver.Endpoint) driver.Send {
	p.t.Helper()
	send, err := driver.DeclarePublisher(p.a, ep)
	p.declared(err, "declare a publisher")
	return send
}

// subscriber declares ep to be received by b.
func (p *pair[M, Req, Res]) subscriber(ep driver.Endpoint, r driver.Reading) driver.Receive {
	p.t.Helper()
	receive, err := driver.DeclareSubscriber(p.b, ep, r)
	p.declared(err, "declare a subscriber")
	return receive
}

// caller declares ep to be called by a.
func (p *pair[M, Req, Res]) caller(ep driver.Endpoint) driver.Call {
	p.t.Helper()
	call, err := driver.DeclareCaller(p.a, ep)
	p.declared(err, "declare a caller")
	return call
}

// serve has b answer the requests to ep with f.
func (p *pair[M, Req, Res]) serve(ep driver.Endpoint, f func(req *Req) (*Res, error)) *servant[Req, Res] {
	p.t.Helper()
	s := &servant[Req, Res]{trouble: &p.serving, handling: &p.handling, f: f}
	p.declared(driver.DeclareServer(p.b, ep, s), "declare a server")
	return s
}

// serveToo is serve for a procedure that the transport may have only the other program serve. Then it returns
// false.
func (p *pair[M, Req, Res]) serveToo(ep driver.Endpoint, f func(req *Req) (*Res, error)) bool {
	p.t.Helper()
	err := driver.DeclareServer(p.b, ep, &servant[Req, Res]{trouble: &p.serving, handling: &p.handling, f: f})
	if errors.Is(err, errors.ErrUnsupported) {
		return false
	}
	p.must(err, "declare a server")
	return true
}

func (p *pair[M, Req, Res]) answer(req *Req) (*Res, error) { return p.Response(req), nil }

// reply is answer for a handler that sees to the answers by hand.
func (p *pair[M, Req, Res]) reply(req *Req, _ driver.Message, answer driver.Answer) {
	_ = answer(context.Background(), p.Response(req), nil)
}

// serveAndCount has b answer the requests to ep as it should, and counts them by their numbers. f, if there
// is one, says what else becomes of one.
func (p *pair[M, Req, Res]) serveAndCount(ep driver.Endpoint, f func(i int)) *tally {
	p.t.Helper()
	var handled tally
	p.serve(ep, func(req *Req) (*Res, error) {
		i := which(req, p.Request, p.Equal)
		handled.add(i)
		if f != nil {
			f(i)
		}
		return p.Response(req), nil
	})
	return &handled
}

// serveByHand has handle see to the answers to the requests to ep. What the driver says of the procedure
// goes to the trouble that it returns.
func (p *pair[M, Req, Res]) serveByHand(ep driver.Endpoint, handle func(req *Req, m driver.Message, answer driver.Answer)) *trouble {
	p.t.Helper()
	h := byHand{&trouble{}, &p.handling, func(m driver.Message, answer driver.Answer) {
		req := new(Req)
		if err := m.Decode(req); err != nil {
			_ = answer(context.Background(), nil, err)
			return
		}
		handle(req, m, answer)
	}}
	p.declared(driver.DeclareServer(p.b, ep, h), "declare a server")
	return h.trouble
}

// declared is must for what a driver may be unable to do.
func (p *pair[M, Req, Res]) declared(err error, what string) {
	p.t.Helper()
	if errors.Is(err, errors.ErrUnsupported) {
		what += ", as each of the two programs has to for whatever the suite describes"
	}
	p.must(err, what)
}

func (p *pair[M, Req, Res]) open() {
	p.t.Helper()
	p.openOne(p.b)
	p.openOne(p.a)
}

func (p *pair[M, Req, Res]) openOne(d driver.Driver) {
	p.t.Helper()
	ctx, cancel := p.within(p.Patience / 2)
	defer cancel()
	p.must(p.returns("Open", func() error { return d.Open(ctx) }), "open")
}

func (p *pair[M, Req, Res]) recorder() *recorder[M] {
	return &recorder[M]{ignore: func(m *M) bool { return p.Equal(m, p.Message(0)) }}
}

func (p *pair[M, Req, Res]) history() *history[M] {
	return &history[M]{number: func(m *M) int { return which(m, p.Message, p.Equal) }}
}

// which returns the number of v among those that of makes, or -1 if it is none of them.
func which[T any](v *T, of func(i int) *T, equal func(a, b any) bool) int {
	for i := range many + 1 {
		if equal(v, of(i)) {
			return i
		}
	}
	return -1
}

func (p *pair[M, Req, Res]) receive(receive driver.Receive, s driver.Sink) (stop func() error) {
	p.t.Helper()
	p.must(p.returns("Receive", func() (err error) {
		stop, err = receive(s)
		return err
	}), "start receiving")
	return stop
}

// start starts receiving, until the check ends.
func (p *pair[M, Req, Res]) start(receive driver.Receive) *recorder[M] {
	p.t.Helper()
	r := p.recorder()
	p.startInto(receive, r)
	return r
}

func (p *pair[M, Req, Res]) startInto(receive driver.Receive, s driver.Sink) {
	p.t.Helper()
	p.stops = append(p.stops, p.receive(receive, s))
}

// follow starts receiving into a history, until the check ends.
func (p *pair[M, Req, Res]) follow(receive driver.Receive) *history[M] {
	p.t.Helper()
	h := p.history()
	p.startInto(receive, h)
	return h
}

// errAnother is why a call is given up, and what a handler fails with. A program that
// asks for several things ends one for what another came to, which says nothing about
// the one it ends.
var errAnother = fmt.Errorf("another request was %w", driver.ErrNotSent)

// asked makes a call, for what it says other than the answer.
func asked(ctx context.Context, call driver.Call, req any) error {
	_, err := call(ctx, req)
	return err
}

// pending is a call that waits for its answer until it is given up, or a Send that waits for its turn.
type pending struct {
	done   chan struct{}
	err    error // once it is done
	cancel func()
}

func (p *pair[M, Req, Res]) background(call driver.Call, req *Req) *pending {
	return p.inBackground(func(ctx context.Context) error { return asked(ctx, call, req) })
}

func (p *pair[M, Req, Res]) inBackground(f func(ctx context.Context) error) *pending {
	ctx, cancel := context.WithCancelCause(p.t.Context())
	c := &pending{done: make(chan struct{}), cancel: func() { cancel(errAnother) }}
	go func() {
		defer close(c.done)
		c.err = f(ctx)
	}()
	return c
}

// waits reports whether c has not returned yet.
func (c *pending) waits() bool {
	select {
	case <-c.done:
		return false
	default:
		return true
	}
}

// sent waits until the calls have reached whoever there is. One that has reached somebody
// returns with the answer, and most others with an error, so it seldom takes long. Where
// they go on waiting there has to be an end to it, but not as soon as Settle: a request
// that is merely slow on a busy machine would then be taken for one that was held back.
func (p *pair[M, Req, Res]) sent(calls ...*pending) {
	enough, cancel := p.within(p.aMoment())
	defer cancel()
	for _, c := range calls {
		select {
		case <-c.done:
		case <-enough.Done():
		}
	}
}

// giveUp ends what is pending and returns its error.
func (p *pair[M, Req, Res]) giveUp(c *pending) error {
	p.t.Helper()
	c.cancel()
	return p.returns("what was given up", func() error {
		<-c.done
		return c.err
	})
}

// ask makes a call, and gives it up before the check runs out of patience.
func (p *pair[M, Req, Res]) ask(call driver.Call, req *Req) (driver.Message, error) {
	ctx, cancel := p.within(p.Patience / 2)
	defer cancel()
	return call(ctx, req)
}

// askThrough makes a call that asker can give up only until the request leaves.
func (p *pair[M, Req, Res]) askThrough(asker context.Context, call driver.Call, req *Req) (driver.Message, error) {
	ctx, release := leaving.Until(asker)
	defer release()
	ctx, cancel := context.WithTimeout(ctx, p.Patience/2)
	defer cancel()
	return call(ctx, req)
}

// gets makes a call that has to get its own answer, and not only when everybody
// else has given up.
func (p *pair[M, Req, Res]) gets(call driver.Call, req *Req) {
	p.t.Helper()
	var m driver.Message
	p.must(p.returns("another call", func() (err error) {
		m, err = p.ask(call, req)
		return err
	}), "another call")
	p.isAnswer("another call", m, req)
}

// reached waits until g holds something up. If nothing gets there, the failure says that it
// did not, and what went wrong on the way.
func (p *pair[M, Req, Res]) reached(g *gate, itDidNot string, on *trouble) {
	p.t.Helper()
	select {
	case <-g.reached:
	case <-time.After(p.Patience):
		p.t.Fatalf("%s within %v%s", itDidNot, p.Patience, on.why())
	}
}

// interrupt loses the connection, and returns what mends it.
func (p *pair[M, Req, Res]) interrupt() (mend func()) {
	var mended func()
	p.unlabelled(func() { mended = p.Interrupt(p.t, p.a, p.b) })
	return func() { p.unlabelled(mended) }
}

// unlabelled calls what the driver's test does. That has not the label of the check, for a broker that is
// started again is not the driver's.
func (p *pair[M, Req, Res]) unlabelled(f func()) {
	pprof.SetGoroutineLabels(context.Background())
	defer pprof.SetGoroutineLabels(p.labelled)
	f()
}

// late has look see what a subscription receives that starts now, and ends it.
func (p *pair[M, Req, Res]) late(receive driver.Receive, look func(r *recorder[M])) {
	p.t.Helper()
	r := p.recorder()
	p.during(receive, r, func() { look(r) })
}

// during calls f while there is a subscription into r.
func (p *pair[M, Req, Res]) during(receive driver.Receive, r *recorder[M], f func()) {
	p.t.Helper()
	stop := p.receive(receive, r)
	defer func() { p.must(p.returns("stop", stop), "stop receiving") }()
	f()
}

// close ends whatever has not ended yet. Nothing is in progress any more when a driver
// closes: it may rely on that.
func (p *pair[M, Req, Res]) close() {
	p.t.Helper()
	p.stopAll()
	p.answered()
	for _, one := range []struct {
		d    *driver.Driver
		does string
	}{{&p.a, "sends and calls"}, {&p.b, "receives and serves"}} {
		if err := p.leave(one.d); !p.apart {
			p.must(err, "close the program that "+one.does)
		}
	}
}

// stopAll ends the subscriptions that were to go on until the check ends.
func (p *pair[M, Req, Res]) stopAll() {
	p.t.Helper()
	stops := p.stops
	p.stops = nil
	for _, stop := range slices.Backward(stops) {
		p.must(p.returns("stop", stop), "stop receiving")
	}
}

// answered waits until every request that has arrived is.
func (p *pair[M, Req, Res]) answered() {
	p.t.Helper()
	if !p.await(func() bool { return p.handling.Load() == 0 }) {
		p.t.Fatalf("%d answers were not taken within %v", p.handling.Load(), p.Patience)
	}
}

// leave closes one of the programs, unless that has been done, and returns what that says.
func (p *pair[M, Req, Res]) leave(d *driver.Driver) error {
	p.t.Helper()
	if *d == nil {
		return nil
	}
	closing := (*d).Close
	*d = nil
	return p.returns("Close", closing)
}

// ready waits until the transport takes what a sends. One with connections may
// have none yet when Open returns, or when a lost one could be had again.
func (p *pair[M, Req, Res]) ready(send driver.Send) {
	p.t.Helper()
	var err error
	if !p.await(func() bool {
		err = p.try(send, p.Message(0))
		return err == nil
	}) {
		p.t.Fatalf("nothing could be sent within %v: %v", p.Patience, err)
	}
}

// connect waits until what a sends reaches r. Programs may take a while to find
// each other, and what is sent before that is lost. It sends message 0, which a
// recorder does not record.
func (p *pair[M, Req, Res]) connect(send driver.Send, r *recorder[M]) {
	p.t.Helper()
	if !p.await(func() bool {
		p.ready(send)
		return r.connected.Load()
	}) {
		_ = p.try(send, p.Message(1))
		if time.Sleep(p.aMoment()); len(r.messages()) > 0 {
			p.t.Fatalf("message 1 arrived, and none that has nothing set did within %v", p.Patience)
		}
		p.t.Fatalf("no message arrived within %v%s", p.Patience, r.why())
	}
	// Those that are still on their way are not to arrive among the check's own.
	time.Sleep(p.Settle)
}

// reaches is connect for a history, which begins anew then. who is for the failure.
func (p *pair[M, Req, Res]) reaches(who string, send driver.Send, h *history[M]) {
	p.t.Helper()
	h.forget()
	p.arrives(who, send, h)
	p.settled(h)
}

// arrives sends until something reaches h.
func (p *pair[M, Req, Res]) arrives(who string, send driver.Send, h *history[M]) {
	p.t.Helper()
	if !p.await(func() bool {
		p.ready(send)
		return h.heard()
	}) {
		p.t.Fatalf("%s: nothing arrives within %v", who, p.Patience)
	}
}

// settled waits for what is still on its way, and has the histories begin anew.
func (p *pair[M, Req, Res]) settled(hs ...*history[M]) {
	time.Sleep(p.Settle)
	for _, h := range hs {
		h.forget()
	}
}

// connectProcedure waits until a call is answered.
func (p *pair[M, Req, Res]) connectProcedure(call driver.Call) {
	p.t.Helper()
	var why error
	answered := func(req *Req) bool {
		ctx, cancel := p.within(p.aMoment())
		defer cancel()
		err := p.returns("a call", func() error { return asked(ctx, call, req) })
		if why == nil || !ended(ctx, err) { // which says less than what was wrong before
			why = err
		}
		return err == nil
	}
	if p.await(func() bool { return answered(p.Request(0)) }) {
		return
	}
	last := why
	if answered(p.Request(1)) {
		p.t.Fatalf("request 1 was answered, and none that has nothing set was within %v: %v", p.Patience, last)
	}
	p.t.Fatalf("no call was answered within %v: %v%s", p.Patience, last, p.serving.why())
}

func (p *pair[M, Req, Res]) send(send driver.Send, m *M) {
	p.t.Helper()
	p.must(p.try(send, m), "send")
}

func (p *pair[M, Req, Res]) try(send driver.Send, m *M) error {
	return p.returns("Send", func() error { return p.sendNow(send, m) })
}

// sendNow is try for any goroutine. Whoever waits for that says so if it does not return.
func (p *pair[M, Req, Res]) sendNow(send driver.Send, m *M) error {
	ctx, cancel := p.within(p.Patience)
	defer cancel()
	return send(ctx, m)
}

// flood sends the messages without looking at what comes of it. Unlike sendAll
// it may run on any goroutine.
func (p *pair[M, Req, Res]) flood(ctx context.Context, send driver.Send) {
	for i := range messages {
		_ = send(ctx, p.Message(i+1))
	}
}

func (p *pair[M, Req, Res]) sendAll(send driver.Send) []*M {
	p.t.Helper()
	var sent []*M
	for i := range messages {
		m := p.Message(i + 1)
		p.send(send, m)
		sent = append(sent, m)
	}
	return sent
}

// expect waits for as many messages as want has, and compares them with it.
func (p *pair[M, Req, Res]) expect(r *recorder[M], want []*M) {
	p.t.Helper()
	p.await(func() bool { return len(r.messages()) >= len(want) })
	time.Sleep(p.Settle) // for one too many
	if got := r.messages(); !slices.EqualFunc(got, want, func(a, b *M) bool { return p.Equal(a, b) }) {
		p.t.Fatalf("received %d messages, %v, not the %d that were sent, %v%s", len(got), texts(got), len(want), texts(want), r.why())
	}
}

// hears waits until h has received the messages want and no other. who is for the failure.
func (p *pair[M, Req, Res]) hears(who string, h *history[M], want []int) {
	p.t.Helper()
	p.await(func() bool { return len(h.messages()) >= len(want) })
	time.Sleep(p.Settle) // for one too many
	if got := h.messages(); !slices.Equal(got, want) {
		p.t.Fatalf("%s received the messages %v, and %v were sent", who, got, want)
	}
}

// all returns the numbers of what sendAll sends.
func all() (ns []int) {
	for i := range messages {
		ns = append(ns, i+1)
	}
	return ns
}

// numbered is how many messages a check sends that uses allThere, which has the two after them.
const numbered = messages - 2

// allThere waits until whatever was sent before has arrived or never will, since one more message comes
// behind it. It is another one than the last time, as that may still be coming in.
func (p *pair[M, Req, Res]) allThere(send driver.Send, h *history[M]) {
	p.t.Helper()
	h.markers++
	marker, before := numbered+1+h.markers%2, len(h.messages())
	if !p.await(func() bool {
		_ = p.try(send, p.Message(marker))
		return slices.Contains(h.messages()[before:], marker)
	}) {
		p.t.Fatalf("nothing arrives any more within %v", p.Patience)
	}
}

// arrivedAs checks the name under which something has arrived that was sent to want.
func (p *pair[M, Req, Res]) arrivedAs(name *atomic.Value, want string) {
	p.t.Helper()
	if got := name.Load(); got != want {
		p.t.Fatalf("what was sent to %q arrived under the name %q", want, got)
	}
}

// has waits until want is the newest message r received. who and when are for the
// failure: whose r is, and when want was sent.
func (p *pair[M, Req, Res]) has(who string, r *recorder[M], want *M, when string) {
	p.t.Helper()
	if p.await(func() bool { m := r.newest(); return m != nil && p.Equal(m, want) }) {
		return
	}
	if m := r.newest(); m != nil {
		p.t.Fatalf("%s has %+v, not %+v, which was sent %s%s", who, m, want, when, r.why())
	}
	p.t.Fatalf("%s has received nothing, and %+v was sent %s%s", who, want, when, r.why())
}

// ended reports whether err says that ctx has ended.
func ended(ctx context.Context, err error) bool {
	return ctx.Err() != nil && errors.Is(err, ctx.Err())
}

// returns runs f, which has to return. If it does not, the failure shows where the
// driver is.
func (p *pair[M, Req, Res]) returns(what string, f func() error) error {
	p.t.Helper()
	done := make(chan error, 1)
	go func() { done <- f() }()
	select {
	case err := <-done:
		return err
	case <-time.After(p.Patience):
		p.t.Fatalf("%s did not return within %v:\n%s", what, p.Patience, running(p.id))
		return nil
	}
}

func (p *pair[M, Req, Res]) must(err error, what string) {
	p.t.Helper()
	if err != nil {
		p.t.Fatalf("%s: %v", what, err)
	}
}

// ends has f end with its context, which has Settle left, or a moment later.
func (p *pair[M, Req, Res]) ends(why, what string, f func(ctx context.Context) error) {
	p.t.Helper()
	ctx, cancel := p.within(p.Settle)
	defer cancel()
	begun := time.Now()
	_ = p.returns(what, func() error { return f(ctx) })
	if late := time.Since(begun) - p.Settle; late > p.aMoment() {
		p.t.Fatalf("%s, and %s returned %v after its context had ended", why, what, late.Round(time.Millisecond))
	}
}

// aMoment is how long something may take that need not wait for anybody, and that has to end if it does.
func (p *pair[M, Req, Res]) aMoment() time.Duration { return max(p.Patience/10, p.Settle) }

func (p *pair[M, Req, Res]) within(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(p.t.Context(), d)
}

func (p *pair[M, Req, Res]) await(ok func() bool) bool {
	for deadline := time.Now().Add(p.Patience); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if ok() {
			return true
		}
	}
	return false
}
