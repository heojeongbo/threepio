package drivertest

import (
	"context"
	"errors"
	"fmt"
	"runtime/pprof"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/heojeongbo/threepio/driver"
)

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
			time.Sleep(10 * time.Microsecond) // or no time passes in a bubble of synctest if Send never waits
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
	p.must(p.leave(&p.a), "close")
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
			call := p.caller(another(p.Procedure))
			p.serve(another(p.Procedure), p.answer)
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

func (p *pair[M, Req, Res]) refusesPattern() {
	for _, name := range p.patterns() {
		ep := p.Topic
		ep.Name = name
		p.refusesToRead(ep)
	}
}

// patterns are of all kinds. Some of them match the topic.
func (p *pair[M, Req, Res]) patterns() []string {
	root, rest := rooted(p.Topic.Name)
	first, _, _ := strings.Cut(rest, "/")
	return []string{
		root + "{any...}", root + "{one}", anyFirst(p.Topic.Name), p.Topic.Name[:strings.LastIndex(p.Topic.Name, "/")+1] + "{one}",
		root + first + "/{rest...}", p.Topic.Name + "/{rest...}", p.Topic.Name + "/{one}",
	}
}

// rooted returns the slashes that name begins with, which no word of a pattern stands for, and what
// follows them.
func rooted(name string) (root, rest string) {
	rest = strings.TrimLeft(name, "/")
	return name[:len(name)-len(rest)], rest
}

// anyFirst returns a pattern in which any part can stand for the first one of name.
func anyFirst(name string) string {
	root, rest := rooted(name)
	first, _, _ := strings.Cut(rest, "/")
	return root + "{one}" + rest[len(first):]
}

func (p *pair[M, Req, Res]) refusesToRead(ep driver.Endpoint) {
	p.t.Helper()
	_, err := driver.DeclareSubscriber(p.b, ep, driver.Reading{})
	p.unsupported(err, "subscribing to", ep)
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

// theOtherStays has two subscriptions of a topic, and ends one of them, the first or the second. So it does
// with one by name and one by a pattern.
func (p *pair[M, Req, Res]) theOtherStays() {
	send := p.publisher(p.Topic)
	first := p.subscriber(p.Topic, driver.Reading{})
	seconds := []driver.Receive{p.subscriber(p.Topic, driver.Reading{})}
	if p.Pattern.Name != "" {
		seconds = append(seconds, p.subscriber(p.Pattern, driver.Reading{}))
	}
	p.open()
	for _, second := range seconds {
		for _, order := range [][2]driver.Receive{{first, second}, {second, first}} {
			ends, stays := p.history(), p.history()
			stop, stopOther := p.receive(order[0], ends), p.receive(order[1], stays)
			p.reaches("one of two subscriptions", send, ends)
			p.reaches("the other subscription", send, stays)
			p.must(p.returns("stop", stop), "stop receiving")
			p.sendAll(send)
			p.hears("whoever goes on when another subscription has ended", stays, all())
			p.must(p.returns("stop", stopOther), "stop receiving")
		}
	}
}

func (p *pair[M, Req, Res]) atOnceAgain() {
	const who = "a subscription that started as soon as the one before it had stopped"
	send := p.publisher(p.Topic)
	receive := p.subscriber(p.Topic, driver.Reading{})
	p.open()
	h := p.history()
	stop := p.receive(receive, h)
	p.reaches("the first subscription", send, h)
	for range 5 {
		p.must(p.returns("stop", stop), "stop receiving")
		h = p.history()
		stop = p.receive(receive, h)
	}
	p.stops = append(p.stops, stop)
	time.Sleep(p.Settle) // for what the last one has left to do
	p.reaches(who, send, h)
	p.sendAll(send)
	p.hears(who, h, all())
}

func (p *pair[M, Req, Res]) sendsCutShort() {
	send := p.publisher(p.Topic)
	receive := p.subscriber(p.Topic, driver.Reading{})
	p.open()
	h := p.follow(receive)
	one := p.oneSend(send, h)
	for range 5 {
		p.allThere(send, h)
		h.forget()
		errs := p.cutShort("Send", one, sends(send, p.Message))
		p.allThere(send, h)
		for _, n := range h.messages() {
			if err := errs[n]; errors.Is(err, driver.ErrNotSent) {
				p.t.Fatalf("a message was given up and Send said %q, and it arrived", err)
			}
		}
	}
}

// sends returns what sends the i-th message.
func sends[M any](send driver.Send, message func(i int) *M) func(ctx context.Context, i int) error {
	return func(ctx context.Context, i int) error { return send(ctx, message(i)) }
}

// oneSend waits until what is sent reaches h, and returns how long Send takes.
func (p *pair[M, Req, Res]) oneSend(send driver.Send, h *history[M]) time.Duration {
	p.t.Helper()
	p.reaches("the topic", send, h)
	begun := time.Now()
	p.sendAll(send)
	return time.Since(begun) / messages
}

// nobodyKept sends while nobody has subscribed yet, and when nobody is any more.
func (p *pair[M, Req, Res]) nobodyKept() {
	send, other := p.publisher(p.Topic), p.publisher(another(p.Topic))
	receive := p.subscriber(p.Topic, driver.Reading{})
	receiveOther := p.subscriber(another(p.Topic), driver.Reading{})
	p.open()
	there := p.follow(receiveOther)
	for range 2 {
		p.toNobody(send)
		p.reaches("another topic", other, there) // by when nothing is on its way any more
		stop := p.hearsNothingOld(send, receive)
		p.must(p.returns("stop", stop), "stop receiving")
	}
}

// beforeOpen sends before the other program is open, and after its socket, say, was there.
func (p *pair[M, Req, Res]) beforeOpen() {
	send := p.publisher(p.Topic)
	receive := p.subscriber(p.Topic, driver.Reading{})
	p.openOne(p.a)
	p.toNobody(send)
	time.Sleep(p.aMoment()) // for those that are on their way, which would be in time
	p.openOne(p.b)
	p.stops = append(p.stops, p.hearsNothingOld(send, receive))
}

// toNobody sends the messages while nobody takes them. Send may say so, or wait.
func (p *pair[M, Req, Res]) toNobody(send driver.Send) {
	p.t.Helper()
	ctx, cancel := p.within(p.Settle)
	defer cancel()
	_ = p.returns("Send", func() error { p.flood(ctx, send); return nil })
}

func (p *pair[M, Req, Res]) hearsNothingOld(send driver.Send, receive driver.Receive) (stop func() error) {
	p.t.Helper()
	h := p.history()
	stop = p.receive(receive, h)
	time.Sleep(p.Settle)
	if n := len(h.messages()); n > 0 {
		p.t.Fatalf("it received %d messages that were sent while nobody was there to take them", n)
	}
	p.reaches("a subscription that starts when messages were sent to nobody", send, h)
	return stop
}

// together has several goroutines send at once, each some of the messages.
func (p *pair[M, Req, Res]) together() {
	const senders = 4
	send := p.publisher(p.Topic)
	receive := p.subscriber(p.Topic, driver.Reading{})
	p.open()
	h := p.follow(receive)
	p.reaches("the topic", send, h)
	for range 10 {
		h.forget()
		var errs [senders]error
		p.must(p.returns("one of several senders", func() error {
			var sending sync.WaitGroup
			for g := range senders {
				sending.Go(func() {
					for i := g; i < messages; i += senders {
						errs[g] = errors.Join(errs[g], p.sendNow(send, p.Message(i+1)))
					}
				})
			}
			sending.Wait()
			return errors.Join(errs[:]...)
		}), "send")
		p.await(func() bool { return len(h.messages()) >= messages })
		time.Sleep(p.Settle / 4)
		got := h.messages()
		if !slices.Equal(slices.Sorted(slices.Values(got)), all()) {
			p.t.Fatalf("%d goroutines sent %d messages at once, Send returned nil for each, and %d arrived: %v", senders, messages, len(got), got)
		}
		for g := range senders {
			p.inOrder("one of several goroutines", got, func(n int) bool { return (n-1)%senders == g })
		}
	}
}

// inOrder checks that those of the messages got that who has sent arrived in the order in which that was.
func (p *pair[M, Req, Res]) inOrder(who string, got []int, sent func(n int) bool) {
	p.t.Helper()
	last := 0
	for _, n := range got {
		if !sent(n) {
			continue
		}
		if n < last {
			p.t.Fatalf("%s sent message %d before %d, and they arrived the other way round: %v", who, n, last, got)
		}
		last = n
	}
}

// twoSenders has a and b send on one topic at once, and read it. Whether a program hears itself is its
// driver's.
func (p *pair[M, Req, Res]) twoSenders() {
	const each = messages / 2
	send, receive := p.publisher(p.Topic), p.subscriber(p.Topic, driver.Reading{})
	var reply driver.Send
	var listen driver.Receive
	p.theOtherWay(func() { reply, listen = p.publisher(p.Topic), p.subscriber(p.Topic, driver.Reading{}) })
	p.open()
	there, here := p.follow(receive), p.follow(listen)
	p.reaches("one program", send, there)
	p.reaches("the other program", reply, here)
	time.Sleep(p.Settle)
	there.forget()
	here.forget()

	from := func(first int, send driver.Send) func() {
		return func() {
			for i := range each {
				_ = p.sendNow(send, p.Message(first+i))
			}
		}
	}
	p.must(p.returns("one of several Sends", func() error {
		var both sync.WaitGroup
		both.Go(from(1, send))
		both.Go(from(1+each, reply))
		both.Wait()
		return nil
	}), "send")
	hears := func(who string, h *history[M], from int) {
		p.t.Helper()
		theirs := func() []int {
			return slices.DeleteFunc(h.messages(), func(n int) bool { return n < from || n >= from+each })
		}
		p.await(func() bool { return len(theirs()) >= each })
		time.Sleep(p.Settle)
		if got, want := theirs(), all()[from-1:from-1+each]; !slices.Equal(got, want) {
			p.t.Fatalf("two programs sent on one topic at once, and of the messages %v of one the other received %v", want, got)
		}
	}
	hears("one program", there, 1)
	hears("the other program", here, 1+each)
}

// otherWay has b send and call, and a receive and serve, unless only b can serve that.
func (p *pair[M, Req, Res]) otherWay() {
	p.a, p.b = p.b, p.a
	both := &both[M, Req, Res]{pair: p, r: p.recorder()}
	if p.Topic.Name != "" {
		both.send, both.receive = p.publisher(p.Topic), p.subscriber(p.Topic, driver.Reading{})
	}
	if p.Procedure.Name != "" && p.serveToo(p.Procedure, p.answer) {
		both.call = p.caller(p.Procedure)
	}
	p.open()
	both.start()
	both.work()
	if both.send != nil {
		p.expect(both.r, p.sendAll(both.send))
	}
	if both.call != nil {
		p.oneCall(both.call)
	}
}

func (p *pair[M, Req, Res]) readersApart() {
	send := p.publisher(p.Topic)
	before := p.subscriber(p.Topic, driver.Reading{})
	seldom := p.subscriber(p.Topic, driver.Reading{Every: p.Settle / 2})
	after := p.subscriber(p.Topic, driver.Reading{})
	p.open()
	hs := []*history[M]{p.follow(before), p.follow(seldom), p.follow(after)}
	for _, h := range hs {
		p.reaches("one of several readers", send, h)
	}
	for _, h := range hs {
		h.forget()
	}
	p.sendAll(send)
	p.hears("who asked for every message, before somebody who did not,", hs[0], all())
	p.hears("who asked for every message, after somebody who did not,", hs[2], all())
}

// staysLast goes on where seldom ends.
func (p *pair[M, Req, Res]) staysLast() {
	send := p.publisher(p.Topic)
	receive := p.subscriber(p.Topic, driver.Reading{Every: p.Settle / 2})
	p.open()
	h := p.follow(receive)
	p.reaches("the topic", send, h)
	p.sendAll(send)
	p.await(func() bool { return h.newest() == messages })
	time.Sleep(2 * p.Settle) // for one that comes after it
	if got := h.messages(); h.newest() != messages || !slices.IsSorted(got) {
		p.t.Fatalf("the messages 1 to %d were sent in this order, and who asked for the newest now and then received %v", messages, got)
	}
}

func (p *pair[M, Req, Res]) declaredTwice() {
	first, second := p.publisher(p.Topic), p.publisher(p.Topic)
	receive := p.subscriber(p.Topic, driver.Reading{})
	p.open()
	h := p.follow(receive)
	p.reaches("the second publisher of a topic in a program", second, h)
	p.reaches("the first publisher of a topic in a program", first, h)
}

// namesApart tries names that some transports cannot tell from one another, or that mean something to
// them. A driver may refuse them.
func (p *pair[M, Req, Res]) namesApart() {
	name := p.Topic.Name
	parent := name[:strings.LastIndex(name, "/")+1]
	long := name + "/" + strings.Repeat("x", 100)
	type topic struct {
		name    string
		send    driver.Send
		receive driver.Receive
	}
	topics := []topic{{name, p.publisher(p.Topic), p.subscriber(p.Topic, driver.Reading{})}}
	for _, other := range []string{
		strings.ReplaceAll(name, "/", "."), strings.ReplaceAll(name, "/", "_"), strings.ReplaceAll(name, "/", "-"),
		strings.ToUpper(name), name + "/", "/" + name, name + " ",
		parent + "+", parent + "*", parent + "#", parent + ">", parent + "**",
		long + "1", long + "2",
	} {
		ep := p.Topic
		ep.Name = other
		send, err := driver.DeclarePublisher(p.a, ep)
		receive, err2 := driver.DeclareSubscriber(p.b, ep, driver.Reading{})
		if other != name && err == nil && err2 == nil {
			topics = append(topics, topic{other, send, receive})
		}
	}
	p.open()
	var hs []*history[M]
	for _, t := range topics {
		hs = append(hs, p.follow(t.receive))
	}
	for i, t := range topics {
		p.arrives(fmt.Sprintf("the topic %q, which the driver has accepted", t.name), t.send, hs[i])
	}
	p.settled(hs...)
	for i, t := range topics {
		p.send(t.send, p.Message(i+1))
	}
	p.await(func() bool { return !slices.ContainsFunc(hs, func(h *history[M]) bool { return h.newest() == 0 }) })
	time.Sleep(p.Settle)
	for i, t := range topics {
		if got := hs[i].messages(); !slices.Equal(got, []int{i + 1}) {
			p.t.Fatalf("each of %d topics was sent a message with a number of its own, and who reads %q, which was sent %d, received %v", len(topics), t.name, i+1, got)
		}
	}
}

func (p *pair[M, Req, Res]) sameAgain() {
	send := p.publisher(p.Topic)
	receive := p.subscriber(p.Topic, driver.Reading{})
	p.open()
	h := p.follow(receive)
	p.reaches("the topic", send, h)
	for range 3 {
		p.send(send, p.Message(1))
	}
	p.hears("whoever waits for a sign of life, which is always the same message,", h, []int{1, 1, 1})
}

// slowToDecode sends faster than a sink decodes, for a driver that gives it a buffer which is read into again.
func (p *pair[M, Req, Res]) slowToDecode() {
	send, receive := p.publisher(p.Topic), p.subscriber(p.Topic, driver.Reading{})
	p.open()
	h := p.history()
	h.pause = 200 * time.Microsecond
	p.startInto(receive, h)
	p.reaches("the topic", send, h)
	for i := range many {
		p.send(send, p.Message(i+1))
	}
	p.await(func() bool { return h.newest() == many })
	time.Sleep(p.Settle)
	last := 0
	for _, n := range h.messages() { // one may be lost, where nobody waits for a sink
		if n <= last {
			p.t.Fatalf("messages were sent faster than they are decoded, and after message %d came %d", last, n)
		}
		last = n
	}
	if last != many {
		p.t.Fatalf("messages were sent faster than they are decoded, and of %d the last to arrive is %d", many, last)
	}
}

// peerGone closes b and has a go on.
func (p *pair[M, Req, Res]) peerGone() {
	both := p.both()
	p.open()
	both.start()
	both.work()
	p.stopAll()
	p.answered()
	p.must(p.leave(&p.b), "close")
	for i := range 3 {
		if both.send != nil {
			p.ends("the other program has closed", "Send", func(ctx context.Context) error { return both.send(ctx, p.Message(i+1)) })
		}
		if both.call != nil {
			p.ends("the other program has closed", "a call", func(ctx context.Context) error { return asked(ctx, both.call, p.Request(i+1)) })
		}
	}
}

// goneSoon closes both programs. try waits for what they have started for as long as it has patience, which
// lets a Close pass that leaves the rest to a goroutine.
func (p *pair[M, Req, Res]) goneSoon() {
	both := p.both()
	p.open()
	both.start()
	both.work()
	p.close()
	pprof.SetGoroutineLabels(context.Background()) // since this goroutine is none of them
	defer pprof.SetGoroutineLabels(p.labelled)
	for begun := time.Now(); running(p.id) != ""; time.Sleep(p.Settle / 10) {
		if time.Since(begun) > p.aMoment() {
			p.t.Fatalf("Close returned %v ago, and this is still running:\n%s", p.aMoment(), running(p.id))
		}
	}
}

// matches reads two topics by patterns of all kinds, and compares what comes with [driver.Match].
func (p *pair[M, Req, Res]) matches() {
	var names []string // of what the driver takes, which may not be all
	var receives []driver.Receive
	for _, name := range append(p.patterns(), p.Pattern.Name) {
		ep := p.Topic
		ep.Name = name
		if receive, err := driver.DeclareSubscriber(p.b, ep, driver.Reading{}); err == nil {
			names, receives = append(names, name), append(receives, receive)
		}
	}
	topics := []driver.Endpoint{p.Topic, another(p.Topic)}
	sends := []driver.Send{p.publisher(topics[0]), p.publisher(topics[1])}
	p.open()
	var hs []*history[M]
	for _, receive := range receives {
		hs = append(hs, p.follow(receive))
	}
	for i, ep := range topics {
		for j, name := range names {
			if driver.Match(name, ep.Name) {
				hs[j].forget()
				p.arrives(fmt.Sprintf("%q by the pattern %q", ep.Name, name), sends[i], hs[j])
			}
		}
	}
	p.settled(hs...)
	for i := range topics {
		p.send(sends[i], p.Message(i+1))
	}
	time.Sleep(p.aMoment()) // for whoever has yet to receive it
	for i, ep := range topics {
		for j, name := range names {
			got := slices.Contains(hs[j].all(), event{"message", ep.Name, i + 1})
			if want := driver.Match(name, ep.Name); got != want {
				p.t.Fatalf("the pattern %q matches %q: %v. A message on that arrived under this name: %v", name, ep.Name, want, got)
			}
		}
	}
}

// foundLater has nobody publish the topic yet when somebody subscribes to the pattern.
func (p *pair[M, Req, Res]) foundLater() {
	send := p.publisher(p.Topic)
	receive := p.subscriber(p.Pattern, driver.Reading{})
	p.openOne(p.b)
	h := p.follow(receive)
	time.Sleep(p.Settle)
	p.openOne(p.a)
	p.reaches("who subscribed to a pattern before anybody published a topic that it matches", send, h)
}

func (p *pair[M, Req, Res]) patternPlanes() {
	root, _ := rooted(p.Topic.Name)
	ep := p.Topic
	ep.Name = root + "{any...}"
	if _, err := driver.DeclareSubscriber(p.b, ep, driver.Reading{}); err != nil {
		p.t.Skipf("it is refused: %v", err)
	}
	p.nothingBut("the pattern "+ep.Name, ep, p.Topic)
}

// patternSeldom has one topic of a pattern go on when another one has had its last message.
func (p *pair[M, Req, Res]) patternSeldom() {
	first, second := p.Topic, another(p.Topic)
	ep := p.Topic
	ep.Name = p.Topic.Name[:strings.LastIndex(p.Topic.Name, "/")+1] + "{one}"
	receive, err := driver.DeclareSubscriber(p.b, ep, driver.Reading{Every: p.Settle / 2})
	if err != nil {
		p.t.Skipf("it is refused: %v", err)
	}
	send, send2 := p.publisher(first), p.publisher(second)
	p.open()
	h := p.follow(receive)
	p.reaches(first.Name, send, h)
	p.reaches(second.Name, send2, h)
	for i := range 3 {
		p.send(send, p.Message(i+1))
	}
	p.send(send2, p.Message(4))
	want := []event{{"message", first.Name, 3}, {"message", second.Name, 4}}
	if !p.await(func() bool { return slices.Contains(h.all(), want[0]) && slices.Contains(h.all(), want[1]) }) {
		p.t.Fatalf("message 3 was the last on %q and 4 on %q, and who reads %q now and then received %v within %v",
			first.Name, second.Name, ep.Name, h.all(), p.Patience)
	}
}
