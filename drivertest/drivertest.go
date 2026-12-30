// Package drivertest checks that a driver keeps what package driver says of it.
//
// A driver's own test describes how to reach it and what to send, and runs the
// suite:
//
//	func TestDriver(t *testing.T) {
//		drivertest.Suite[Reading, ValveRequest, ValveResponse]{
//			Pair:    pair, // two programs that can reach each other
//			Topic:   driver.Endpoint{Name: "temperature"},
//			Message: func(i int) *Reading { return &Reading{Celsius: float64(i)} },
//			...
//		}.Run(t)
//	}
package drivertest

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime/pprof"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/heojeongbo/threepio/driver"
)

// Suite describes a driver to the checks: how to reach it, and what it can
// carry. M is a message, and Req and Res are a request and the response to it.
//
// What the transport cannot do is left empty. Without a Topic or a Procedure the
// checks of topics or procedures are skipped. Without Retained or Pattern the
// driver is checked to refuse such an endpoint.
//
// The names of Topic and Procedure are also used with a 2 after them, and that of
// Procedure for a topic as well, which matters to a transport that has to know its names
// beforehand. So does that each of the two programs sends, reads, calls and serves.
type Suite[M, Req, Res any] struct {
	// Pair returns two programs that can reach each other. Every check asks for
	// two new ones, declares on them, opens them and closes them.
	Pair func(t testing.TB) (a, b driver.Driver)

	// Topic is a topic that is not retained, and Message the i-th of its
	// messages, each different from the others. Message 0 should have nothing set,
	// which some encodings make no bytes of.
	Topic   driver.Endpoint
	Message func(i int) *M

	// Retained is a retained topic of the same messages.
	Retained driver.Endpoint

	// Pattern is a pattern that the name of Topic matches.
	Pattern driver.Endpoint

	// Procedure is a procedure, Request the i-th request to it, each different from
	// the others, and Response the answer to a request.
	Procedure driver.Endpoint
	Request   func(i int) *Req
	Response  func(req *Req) *Res

	// Equal compares two messages, two requests or two responses, given as
	// pointers. The default is reflect.DeepEqual. Protobuf messages need
	// proto.Equal, since two that are the same can differ in what they keep for
	// themselves.
	Equal func(a, b any) bool

	// Interrupt breaks the connection between the two programs, as restarting a
	// broker between them would, and returns what mends it. One of several is
	// enough, where they have more than one. It is also called before they are
	// opened. Without it the checks of a lost connection are skipped.
	//
	// A transport without connections can still come to a halt, as a socket does whose
	// buffer is full. Then Interrupt is what does that.
	Interrupt func(t testing.TB, a, b driver.Driver) (mend func())

	// Patience is how long to wait for what has to happen, such as two programs
	// finding each other. The default is 10 seconds.
	Patience time.Duration

	// Settle is how long to wait to conclude that something does not happen. It
	// has to be longer than a request and its answer take, or a check can miss what is
	// wrong, and shorter than Patience. None fails a driver for being slow. The default is
	// 100 milliseconds.
	Settle time.Duration
}

// Run runs every check as a subtest of t. Do so under the race detector too, which
// sees what comes out right by luck.
func (s Suite[M, Req, Res]) Run(t *testing.T) {
	for _, c := range s.checks() {
		t.Run(c.name, func(t *testing.T) { s.try(t, c) })
	}
}

// messages is how many messages a check sends.
const messages = 20

type check[M, Req, Res any] struct {
	name  string
	needs driver.Endpoint // what the check is about; skipped if it has no name
	run   func(p *pair[M, Req, Res])
}

func (s Suite[M, Req, Res]) checks() []check[M, Req, Res] {
	type p = *pair[M, Req, Res]
	either := cmp.Or(s.Topic, s.Procedure)
	given := func(there bool, ep driver.Endpoint) driver.Endpoint {
		if !there {
			return driver.Endpoint{}
		}
		return ep
	}
	interrupted := func(ep driver.Endpoint) driver.Endpoint { return given(s.Interrupt != nil, ep) }
	cs := []check[M, Req, Res]{
		{"messages arrive in the order they were sent", s.Topic, p.order},
		{"a message is the sender's again when Send returns", s.Topic, p.ownership},
		{"every subscription of a topic receives it", s.Topic, p.fanOut},
		{"a subscription receives its own topic only", s.Topic, p.ownTopic},
		{"a sink is called by one goroutine at a time", s.Topic, p.oneAtATime},
		{"subscriptions start and stop all at once", s.Topic, p.allAtOnce},
		{"nothing arrives once stop has returned, or is still arriving", s.Topic, p.stop},
		{"a late subscriber hears nothing old", s.Topic, p.nothingOld},
		{"the last message arrives however seldom the reader looks", s.Topic, p.seldom},
		{"what Send has taken arrives although the driver closes", s.Topic, p.lastMessages},
		{"a message that is given up before it leaves does not arrive", s.Topic, p.unsent},
		{"what is sent or called while a message is delivered ends with its context", s.Topic, p.fromWithin},
		{"every call gets the answer to its own request", s.Procedure, p.answers},
		{"a call nobody answers ends", s.Procedure, p.nobody},
		{"a request nobody takes is not kept for later", s.Procedure, p.notKept},
		{"a call that is given up returns, and does not say it was not sent", s.Procedure, p.givenUp},
		{"a call that is given up just as its answer arrives holds up nothing", s.Procedure, p.givenUpLate},
		{"a request that is given up before it leaves is not handled", s.Procedure, p.unasked},
		{"an answer that is given up before it leaves does not arrive", s.Procedure, p.unanswered},
		{"an error from the handler is no answer", s.Procedure, p.refusal},
		{"a slow handler holds up nothing else", s.Procedure, p.slowHandler},
		{"a topic and a procedure of the same name are kept apart", given(s.Procedure.Name != "", s.Topic), p.sameName},
		{"what was answered arrives although the driver closes", s.Procedure, p.lastAnswers},
		{"what starts without a connection works once there is one", interrupted(either), p.connectedLater},
		{"a driver that says that the connection is lost also says when it is back", interrupted(either), p.saysSo},
		{"a subscription that starts later is told whether there is a connection", interrupted(s.Topic), p.toldLater},
		{"a lost connection ends no subscription and delays no message", interrupted(s.Topic), p.reconnected},
		{"a retained topic keeps its last message through a lost connection", interrupted(s.Retained), p.kept},
		{"a request is handled once at most, and never late, whatever becomes of the connection", interrupted(s.Procedure), p.handledOnce},
		{"a driver closes without a connection", interrupted(either), p.closedApart},
		{"a driver that was never opened closes", either, p.neverOpened},
	}
	if s.Retained.Name != "" {
		cs = append(cs,
			check[M, Req, Res]{"a late subscriber to a retained topic hears the last message", s.Retained, p.retained},
			check[M, Req, Res]{"a retained topic keeps a message with nothing set", s.Retained, p.nothingSet},
			check[M, Req, Res]{"a retained topic does not keep what is given up before it leaves", s.Retained, p.unkept})
	} else {
		cs = append(cs, check[M, Req, Res]{"a retained topic is refused", s.Topic, p.refusesRetained})
	}
	if s.Pattern.Name != "" {
		cs = append(cs, check[M, Req, Res]{"a pattern receives the topics it matches, under their names", given(s.Topic.Name != "", s.Pattern), p.pattern})
	} else {
		cs = append(cs, check[M, Req, Res]{"a pattern is refused", s.Topic, p.refusesPattern})
	}
	return cs
}

func (s Suite[M, Req, Res]) try(t testing.TB, c check[M, Req, Res]) {
	t.Helper()
	if c.needs.Name == "" {
		t.Skipf("the suite describes nothing to check this with")
	}
	if s.Patience == 0 {
		s.Patience = 10 * time.Second
	}
	if s.Settle == 0 {
		s.Settle = 100 * time.Millisecond
	}
	if s.Equal == nil {
		s.Equal = reflect.DeepEqual
	}
	// A goroutine inherits the labels of the one that starts it, so this finds
	// what the drivers started and nothing that a broker, or another test, did.
	p := &pair[M, Req, Res]{Suite: s, t: t, id: strconv.FormatUint(runs.Add(1), 10)}
	p.a, p.b = s.Pair(t)
	pprof.Do(t.Context(), pprof.Labels(label, p.id), func(ctx context.Context) {
		p.labelled = ctx
		defer p.close()
		c.run(p)
	})
	if !p.await(func() bool { return running(p.id) == "" }) {
		t.Fatalf("Close has returned, and this is still running:\n%s", running(p.id))
	}
}

const label = "threepio/drivertest"

// runs counts the checks, to tell what one of them started from the others'.
var runs atomic.Uint64

// running returns the stacks of the goroutines that were started under the
// label with that value, or by one that was.
func running(id string) string {
	var all, found strings.Builder
	// The only error is that of the writer, which has none.
	_ = pprof.Lookup("goroutine").WriteTo(&all, 1)
	mark := fmt.Sprintf("%q:%q", label, id)
	for block := range strings.SplitSeq(all.String(), "\n\n") {
		if strings.Contains(block, mark) {
			found.WriteString(block + "\n")
		}
	}
	return found.String()
}

// pair is one check at work: a sends and calls, b receives and serves.
type pair[M, Req, Res any] struct {
	Suite[M, Req, Res]
	t    testing.TB
	a, b driver.Driver // nil once closed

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

func (p *pair[M, Req, Res]) order() {
	send := p.publisher(p.Topic)
	receive := p.subscriber(p.Topic, driver.Reading{})
	p.open()
	r := p.start(receive)
	p.connect(send, r)

	want := p.sendAll(send)
	p.expect(r, want)
}

func (p *pair[M, Req, Res]) ownership() {
	send := p.publisher(p.Topic)
	receive := p.subscriber(p.Topic, driver.Reading{})
	p.open()
	r := p.start(receive)
	p.connect(send, r)

	m := p.Message(1)
	p.send(send, m)
	*m = *p.Message(2)
	p.expect(r, []*M{p.Message(1)})
}

func (p *pair[M, Req, Res]) fanOut() {
	send := p.publisher(p.Topic)
	first := p.subscriber(p.Topic, driver.Reading{})
	second := p.subscriber(p.Topic, driver.Reading{})
	p.open()
	r1, r2 := p.start(first), p.start(second)
	p.connect(send, r1)
	p.connect(send, r2)

	want := p.sendAll(send)
	p.expect(r1, want)
	p.expect(r2, want)
}

// ownTopic has two topics, and the name of one begins with that of the other.
func (p *pair[M, Req, Res]) ownTopic() {
	longer := another(p.Topic)
	send1, send2 := p.publisher(p.Topic), p.publisher(longer)
	receive1, receive2 := p.subscriber(p.Topic, driver.Reading{}), p.subscriber(longer, driver.Reading{})
	p.open()
	r1, r2 := p.start(receive1), p.start(receive2)
	p.connect(send1, r1)
	p.connect(send2, r2)

	p.send(send1, p.Message(1))
	p.send(send2, p.Message(2))
	p.expect(r1, []*M{p.Message(1)})
	p.expect(r2, []*M{p.Message(2)})
	p.arrivedAs(&r1.name, p.Topic.Name)
	p.arrivedAs(&r2.name, longer.Name)
}

func (p *pair[M, Req, Res]) oneAtATime() {
	send := p.publisher(p.Topic)
	receive := p.subscriber(p.Topic, driver.Reading{})
	p.open()
	r := p.start(receive)
	p.connect(send, r)
	r.pause.Store(true)

	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() { p.flood(p.t.Context(), send) })
	}
	wg.Wait()
	time.Sleep(p.Settle)
	if r.overlapped.Load() {
		p.t.Fatalf("the sink was called while another call of it was running")
	}
}

// allAtOnce leaves most of it to the race detector.
func (p *pair[M, Req, Res]) allAtOnce() {
	receives := make([]driver.Receive, 4)
	for i := range receives {
		receives[i] = p.subscriber(p.Topic, driver.Reading{})
	}
	p.open()

	errs := make([]error, len(receives))
	var wg sync.WaitGroup
	for i, receive := range receives {
		wg.Go(func() {
			stop, err := receive(p.recorder())
			if err == nil {
				err = stop()
			}
			errs[i] = err
		})
	}
	p.must(p.returns("one of several subscriptions", func() error {
		wg.Wait()
		return errors.Join(errs...)
	}), "start and stop receiving")
}

func (p *pair[M, Req, Res]) stop() {
	send := p.publisher(p.Topic)
	receive := p.subscriber(p.Topic, driver.Reading{})
	p.open()
	p.stopsOnce(send, receive)
	p.stopsOnce(send, receive) // a topic nobody reads any more may be read again
}

func (p *pair[M, Req, Res]) stopsOnce(send driver.Send, receive driver.Receive) {
	p.t.Helper()
	r := p.recorder()
	stop := p.receive(receive, r)
	p.connect(send, r)

	// One message is being delivered for as long as it takes to see whether stop waits for
	// it, and there is always one more on its way.
	block := newGate()
	defer block.open()
	within := block.wait
	r.within.Store(&within)
	r.pause.Store(true)
	var sending sync.WaitGroup
	ctx, enough := context.WithCancel(p.t.Context())
	defer enough()
	sending.Go(func() {
		for ctx.Err() == nil {
			p.flood(ctx, send)
		}
	})
	p.reached(block, "no message arrived", &r.trouble)
	unblock := time.AfterFunc(p.Settle, block.open)
	p.must(p.returns("stop", stop), "stop receiving")
	if unblock.Stop() {
		p.t.Fatalf("stop returned while a message was being delivered")
	}

	r.stopped.Store(true)
	enough()
	sending.Wait()
	p.sendAll(send)
	time.Sleep(p.Settle)
	if r.late.Load() {
		p.t.Fatalf("the sink was called after stop had returned")
	}
}

func (p *pair[M, Req, Res]) nothingOld() {
	send := p.publisher(p.Topic)
	early := p.subscriber(p.Topic, driver.Reading{})
	receive := p.subscriber(p.Topic, driver.Reading{})
	p.open()
	first := p.start(early)
	p.connect(send, first)
	p.expect(first, p.sendAll(send)) // one that is still on its way is not old

	late := p.start(receive)
	time.Sleep(p.Settle) // for an old one to come, before the next takes its place
	p.connect(send, late)
	if n := len(late.messages()); n > 0 {
		p.t.Fatalf("it received %d messages from before it subscribed", n)
	}
}

func (p *pair[M, Req, Res]) seldom() {
	send := p.publisher(p.Topic)
	receive := p.subscriber(p.Topic, driver.Reading{Every: p.Settle / 2})
	p.open()
	r := p.start(receive)
	p.connect(send, r)

	sent := p.sendAll(send)
	p.has("the subscriber", r, sent[len(sent)-1], "last")
}

// lastMessages closes the sender as soon as it has sent.
func (p *pair[M, Req, Res]) lastMessages() {
	send := p.publisher(p.Topic)
	receive := p.subscriber(p.Topic, driver.Reading{})
	p.open()
	r := p.start(receive)
	p.connect(send, r)

	want := p.sendAll(send)
	p.leave(&p.a)
	p.expect(r, want)
}

func (p *pair[M, Req, Res]) unsent() {
	send := p.publisher(p.Topic)
	receive := p.subscriber(p.Topic, driver.Reading{})
	p.open()
	r := p.start(receive)
	p.connect(send, r)

	p.tooLate("Send", func(ctx context.Context, i int) error { return send(ctx, p.Message(i)) })
	time.Sleep(p.Settle)
	if n := len(r.messages()); n > 0 {
		p.t.Fatalf("%d messages arrived that had been given up before they left", n)
	}
	p.expect(r, p.sendAll(send)) // which it does not hold up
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

// fromWithin has the sink itself send and call, as it does if the program's decoder looks
// something up. That is not for a decoder to do, and need not get it anywhere. But it has
// to end, and messages have to arrive again afterwards.
func (p *pair[M, Req, Res]) fromWithin() {
	send := p.publisher(p.Topic)
	receive := p.subscriber(p.Topic, driver.Reading{})
	var uses []func(ctx context.Context) error
	p.theOtherWay(func() {
		reply := p.publisher(another(p.Topic))
		uses = append(uses, func(ctx context.Context) error { return reply(ctx, p.Message(1)) })
		if p.Procedure.Name != "" {
			call := p.caller(p.Procedure)
			p.serve(p.Procedure, p.answer)
			uses = append(uses, func(ctx context.Context) error { return asked(ctx, call, p.Request(1)) })
		}
	})
	p.open()
	r := p.start(receive)
	p.connect(send, r)

	begins, over := newGate(), make(chan struct{})
	begins.open() // it only tells
	within := func() {
		defer close(over)
		begins.wait()
		for _, use := range uses {
			ctx, cancel := p.within(p.Settle)
			_ = use(ctx)
			cancel()
		}
	}
	r.within.Store(&within)
	want := p.sendAll(send)
	p.reached(begins, "no message arrived", &r.trouble)
	_ = p.returns("what the sink sends and calls", func() error { <-over; return nil })
	p.expect(r, want)
}

func (p *pair[M, Req, Res]) retained() {
	send := p.publisher(p.Retained)
	early := p.subscriber(p.Retained, driver.Reading{})
	receive := p.subscriber(p.Retained, driver.Reading{})
	p.open()

	// At once: what seldom changes is often sent only as the program starts, when
	// there may be no connection yet.
	sent := p.sendAll(send)
	last := sent[len(sent)-1]
	p.late(receive, func(r *recorder[M]) { p.has("a late subscriber", r, last, "before it subscribed") })
	time.Sleep(p.Settle)

	// Who comes back is as late as who came late, and so is who joins another, whether or
	// not that one has heard it by then.
	hearsIt := func(r *recorder[M]) {
		p.t.Helper()
		p.expect(r, []*M{last})
	}
	p.late(receive, hearsIt)
	other := p.start(early)
	p.late(receive, hearsIt)
	hearsIt(other)
	p.late(receive, hearsIt)
}

// nothingSet ends with a message that may be no bytes at all. A broker can take
// that for a wish to forget the topic, as MQTT does.
func (p *pair[M, Req, Res]) nothingSet() {
	send := p.publisher(p.Retained)
	receive := p.subscriber(p.Retained, driver.Reading{})
	p.open()
	p.send(send, p.Message(1))
	p.send(send, p.Message(0))
	time.Sleep(p.Settle)

	r := &recorder[M]{} // which records that one too
	p.stops = append(p.stops, p.receive(receive, r))
	p.has("a late subscriber", r, p.Message(0), "before it subscribed")
}

func (p *pair[M, Req, Res]) unkept() {
	send := p.publisher(p.Retained)
	receive := p.subscriber(p.Retained, driver.Reading{})
	p.open()
	p.send(send, p.Message(1))
	p.tooLate("Send", func(ctx context.Context, i int) error { return send(ctx, p.Message(i)) })
	time.Sleep(p.Settle)
	p.late(receive, func(r *recorder[M]) { p.expect(r, []*M{p.Message(1)}) })
	p.send(send, p.Message(2)) // which it does not hold up
	p.late(receive, func(r *recorder[M]) { p.has("a subscriber", r, p.Message(2), "after those") })
}

// kept loses the connection as restarting a broker does, which may then have
// forgotten what it kept, and sends a message while there is none.
func (p *pair[M, Req, Res]) kept() {
	send := p.publisher(p.Retained)
	early := p.subscriber(p.Retained, driver.Reading{})
	receive := p.subscriber(p.Retained, driver.Reading{})
	p.open()
	first, second := p.Message(1), p.Message(2)
	p.send(send, first)
	r := p.start(early)
	p.has("a subscriber", r, first, "before the connection was lost")

	p.interrupt()()
	p.late(receive, func(r *recorder[M]) { p.has("a late subscriber", r, first, "before the connection was lost") })

	mend := p.interrupt()
	p.send(send, second)
	mend()
	p.late(receive, func(r *recorder[M]) { p.has("a late subscriber", r, second, "while there was no connection") })
	p.has("a subscriber from before", r, second, "while there was no connection")
}

func (p *pair[M, Req, Res]) refusesRetained() {
	ep := p.Topic
	ep.Retained = true
	_, err := driver.DeclarePublisher(p.a, ep)
	p.unsupported(err, "publishing", ep)
	p.refusesToRead(ep)
}

func (p *pair[M, Req, Res]) refusesPattern() {
	ep := p.Topic
	ep.Name = "{any...}"
	p.refusesToRead(ep)
}

func (p *pair[M, Req, Res]) refusesToRead(ep driver.Endpoint) {
	p.t.Helper()
	_, err := driver.DeclareSubscriber(p.b, ep, driver.Reading{})
	p.unsupported(err, "subscribing to", ep)
}

func (p *pair[M, Req, Res]) unsupported(err error, op string, ep driver.Endpoint) {
	p.t.Helper()
	if !errors.Is(err, errors.ErrUnsupported) {
		p.t.Fatalf("%s %+v returned %v, not an error that wraps errors.ErrUnsupported", op, ep, err)
	}
}

// pattern has the same program read the topic by its name too. A broker can then send a
// message once for each of the two, as MQTT allows, and neither may hear it twice.
func (p *pair[M, Req, Res]) pattern() {
	send := p.publisher(p.Topic)
	receive := p.subscriber(p.Pattern, driver.Reading{})
	byName := p.subscriber(p.Topic, driver.Reading{})
	p.open()
	r, named := p.start(receive), p.start(byName)
	p.connect(send, r)
	p.connect(send, named)

	want := p.sendAll(send)
	p.expect(r, want)
	p.expect(named, want)
	p.arrivedAs(&r.name, p.Topic.Name)
}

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

// isAnswer checks that who has got the answer to req.
func (p *pair[M, Req, Res]) isAnswer(who string, m driver.Message, req *Req) {
	p.t.Helper()
	got, want := new(Res), p.Response(req)
	p.must(m.Decode(got), "decode the answer")
	if !p.Equal(got, want) {
		p.t.Fatalf("%s got %+v, not %+v", who, got, want)
	}
}

// nobody calls a procedure that b does not serve, although it serves another one.
func (p *pair[M, Req, Res]) nobody() {
	call := p.caller(another(p.Procedure))
	p.serve(p.Procedure, p.answer)
	p.open()

	ctx, cancel := p.within(p.Settle)
	defer cancel()
	err := p.returns("the call", func() error { return asked(ctx, call, p.Request(1)) })
	if !errors.Is(err, driver.ErrNotSent) && !ended(ctx, err) {
		p.t.Fatalf("it returned %v, which wraps neither driver.ErrNotSent nor the error of its context", err)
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
	if err := p.giveUp(first); !errors.Is(err, context.Canceled) || errors.Is(err, driver.ErrNotSent) {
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
		ctx, cancel := p.within(p.Patience / 10)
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
	ctx, cancel := p.within(p.Settle)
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
	p.leave(&p.b)
	for range messages {
		p.must(p.returns("a call", func() error { return <-called }), "a call that was answered before the driver closed")
	}
}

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
	if !p.await(func() bool { return !both.r.failing() && !p.serving.failing() }) {
		p.t.Fatalf("the connection is back, and the driver has not said so within %v%s%s", p.Patience, both.r.why(), p.serving.why())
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
	p.close()
}

func (p *pair[M, Req, Res]) neverOpened() { p.both() }

// both is a topic and a procedure, or whichever there is.
type both[M, Req, Res any] struct {
	*pair[M, Req, Res]
	send    driver.Send
	receive driver.Receive
	call    driver.Call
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
		p.serve(p.Procedure, p.answer)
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
	p.must(err, "declare a publisher")
	return send
}

// subscriber declares ep to be received by b.
func (p *pair[M, Req, Res]) subscriber(ep driver.Endpoint, r driver.Reading) driver.Receive {
	p.t.Helper()
	receive, err := driver.DeclareSubscriber(p.b, ep, r)
	p.must(err, "declare a subscriber")
	return receive
}

// caller declares ep to be called by a.
func (p *pair[M, Req, Res]) caller(ep driver.Endpoint) driver.Call {
	p.t.Helper()
	call, err := driver.DeclareCaller(p.a, ep)
	p.must(err, "declare a caller")
	return call
}

// serve has b answer the requests to ep with f.
func (p *pair[M, Req, Res]) serve(ep driver.Endpoint, f func(req *Req) (*Res, error)) *servant[Req, Res] {
	p.t.Helper()
	s := &servant[Req, Res]{trouble: &p.serving, handling: &p.handling, f: f}
	p.must(driver.DeclareServer(p.b, ep, s), "declare a server")
	return s
}

func (p *pair[M, Req, Res]) answer(req *Req) (*Res, error) { return p.Response(req), nil }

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

func (p *pair[M, Req, Res]) receive(receive driver.Receive, r *recorder[M]) (stop func() error) {
	p.t.Helper()
	p.must(p.returns("Receive", func() (err error) {
		stop, err = receive(r)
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

func (p *pair[M, Req, Res]) startInto(receive driver.Receive, r *recorder[M]) {
	p.t.Helper()
	p.stops = append(p.stops, p.receive(receive, r))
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

// pending is a call that waits for its answer until it is given up.
type pending struct {
	done   chan struct{}
	err    error // once it is done
	cancel func()
}

func (p *pair[M, Req, Res]) background(call driver.Call, req *Req) *pending {
	ctx, cancel := context.WithCancelCause(p.t.Context())
	c := &pending{done: make(chan struct{}), cancel: func() { cancel(errAnother) }}
	go func() {
		defer close(c.done)
		c.err = asked(ctx, call, req)
	}()
	return c
}

// sent waits until the calls have reached whoever there is. One that has reached somebody
// returns with the answer, and most others with an error, so it seldom takes long. Where
// they go on waiting there has to be an end to it, but not as soon as Settle: a request
// that is merely slow on a busy machine would then be taken for one that was held back.
func (p *pair[M, Req, Res]) sent(calls ...*pending) {
	enough, cancel := p.within(max(p.Settle, p.Patience/10))
	defer cancel()
	for _, c := range calls {
		select {
		case <-c.done:
		case <-enough.Done():
		}
	}
}

// giveUp ends a call and returns its error.
func (p *pair[M, Req, Res]) giveUp(c *pending) error {
	p.t.Helper()
	c.cancel()
	return p.returns("the call", func() error {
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

// interrupt loses the connection, and returns what mends it. Neither has the label
// of the check, for a broker that is started again is not the driver's.
func (p *pair[M, Req, Res]) interrupt() (mend func()) {
	unlabelled := func(f func()) {
		pprof.SetGoroutineLabels(context.Background())
		defer pprof.SetGoroutineLabels(p.labelled)
		f()
	}
	var mended func()
	unlabelled(func() { mended = p.Interrupt(p.t, p.a, p.b) })
	return func() { unlabelled(mended) }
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
	stops := p.stops
	p.stops = nil
	for _, stop := range slices.Backward(stops) {
		p.must(p.returns("stop", stop), "stop receiving")
	}
	p.answered()
	p.leave(&p.a)
	p.leave(&p.b)
}

// answered waits until every request that has arrived is.
func (p *pair[M, Req, Res]) answered() {
	p.t.Helper()
	if !p.await(func() bool { return p.handling.Load() == 0 }) {
		p.t.Fatalf("%d answers were not taken within %v", p.handling.Load(), p.Patience)
	}
}

// leave closes one of the programs, unless that has been done.
func (p *pair[M, Req, Res]) leave(d *driver.Driver) {
	p.t.Helper()
	if *d == nil {
		return
	}
	closing := (*d).Close
	*d = nil
	p.must(p.returns("Close", closing), "close")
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
		p.t.Fatalf("no message arrived within %v%s", p.Patience, r.why())
	}
	// Those that are still on their way are not to arrive among the check's own.
	time.Sleep(p.Settle)
}

func (p *pair[M, Req, Res]) connectProcedure(call driver.Call) {
	p.t.Helper()
	var why error
	if !p.await(func() bool {
		ctx, cancel := p.within(p.Patience / 10)
		defer cancel()
		err := p.returns("a call", func() error { return asked(ctx, call, p.Request(0)) })
		if why == nil || !ended(ctx, err) { // which says less than what was wrong before
			why = err
		}
		return err == nil
	}) {
		p.t.Fatalf("no call was answered within %v: %v%s", p.Patience, why, p.serving.why())
	}
}

func (p *pair[M, Req, Res]) send(send driver.Send, m *M) {
	p.t.Helper()
	p.must(p.try(send, m), "send")
}

func (p *pair[M, Req, Res]) try(send driver.Send, m *M) error {
	ctx, cancel := p.within(p.Patience)
	defer cancel()
	return p.returns("Send", func() error { return send(ctx, m) })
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
	if !p.await(func() bool { m := r.newest(); return m != nil && p.Equal(m, want) }) {
		p.t.Fatalf("%s has %+v, not %+v, which was sent %s%s", who, r.newest(), want, when, r.why())
	}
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

// trouble keeps the last thing a driver reported to have gone wrong, until it
// reports that all is well.
type trouble struct {
	mu   sync.Mutex
	last error
}

// Fail implements [driver.Sink] and [driver.Handler].
func (t *trouble) Fail(err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.last = err
}

// Recover implements [driver.Sink] and [driver.Handler].
func (t *trouble) Recover() { t.Fail(nil) }

func (t *trouble) failing() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.last != nil
}

// why ends the message of a failure with what went wrong on the way.
func (t *trouble) why() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.last == nil {
		return ""
	}
	return fmt.Sprintf("; what was reported last: %v", t.last)
}

// servant is a handler that answers with f.
type servant[Req, Res any] struct {
	*trouble
	handling *atomic.Int32
	f        func(req *Req) (*Res, error)
	handled  atomic.Int32 // requests, whatever became of them
	name     atomic.Value // under which the last one arrived

	unsaid atomic.Int32 // answers that did not get out, as Answer said

	// tooLate has it give up each answer before it leaves.
	tooLate atomic.Bool
	gaveUp  atomic.Int32 // how many it has
	taken   atomic.Int32 // how many of those were taken all the same
}

func (s *servant[Req, Res]) Handle(ctx context.Context, m driver.Message, answer driver.Answer) {
	s.handling.Add(1)
	defer s.handling.Add(-1)
	s.handled.Add(1)
	s.name.Store(m.Name())
	var res any
	req := new(Req)
	err := m.Decode(req)
	if err == nil {
		var v *Res
		if v, err = s.f(req); err == nil {
			res = v
		}
	}
	ctx = context.WithoutCancel(ctx)
	if s.tooLate.Load() {
		ended, cancel := context.WithCancel(ctx)
		cancel()
		if answer(ended, res, err) == nil {
			s.taken.Add(1)
		}
		s.gaveUp.Add(1)
		return
	}
	if err := answer(ctx, res, err); err != nil {
		s.unsaid.Add(1)
		s.Fail(fmt.Errorf("answer: %w", err))
	}
}

// recorder is a sink that keeps what it is given.
type recorder[M any] struct {
	trouble

	// ignore says which message only says that the sender is connected, if any
	// does.
	ignore    func(m *M) bool
	connected atomic.Bool

	// pause has each Deliver take long enough for another to run into it.
	pause atomic.Bool

	// within is what the next Deliver does besides.
	within atomic.Pointer[func()]

	busy       atomic.Bool
	overlapped atomic.Bool
	stopped    atomic.Bool
	late       atomic.Bool
	delivered  atomic.Int32 // messages, whatever they are
	name       atomic.Value // under which the last one arrived

	received sync.Mutex
	got      []*M
}

func (r *recorder[M]) Deliver(m driver.Message) {
	r.delivered.Add(1)
	if r.busy.Swap(true) {
		r.overlapped.Store(true)
	}
	defer r.busy.Store(false)
	if r.pause.Load() {
		time.Sleep(time.Millisecond)
	}
	if f := r.within.Swap(nil); f != nil {
		(*f)()
	}
	if r.stopped.Load() {
		r.late.Store(true)
	}

	v := new(M)
	if err := m.Decode(v); err != nil {
		r.Fail(fmt.Errorf("decode a message: %w", err))
		return
	}
	r.name.Store(m.Name())
	if r.ignore != nil && r.ignore(v) {
		r.connected.Store(true)
		return
	}
	r.received.Lock()
	defer r.received.Unlock()
	r.got = append(r.got, v)
}

// forget has the recorder start again.
func (r *recorder[M]) forget() {
	r.connected.Store(false)
	r.Recover()
	r.received.Lock()
	defer r.received.Unlock()
	r.got = nil
}

func (r *recorder[M]) messages() []*M {
	r.received.Lock()
	defer r.received.Unlock()
	return slices.Clone(r.got)
}

func (r *recorder[M]) newest() *M {
	got := r.messages()
	if len(got) == 0 {
		return nil
	}
	return got[len(got)-1]
}

// gate holds up whoever waits at it until it is opened, and says when somebody does.
type gate struct {
	reached, opened chan struct{}
	reach, open     func()
}

func newGate() *gate {
	g := &gate{reached: make(chan struct{}), opened: make(chan struct{})}
	g.reach = sync.OnceFunc(func() { close(g.reached) })
	g.open = sync.OnceFunc(func() { close(g.opened) })
	return g
}

func (g *gate) wait() {
	g.reach()
	<-g.opened
}

// texts is what a failure shows of several messages.
func texts[T any](ps []*T) []string {
	var ts []string
	for _, p := range ps {
		ts = append(ts, fmt.Sprintf("%+v", p))
	}
	return ts
}
