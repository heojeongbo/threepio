package drivertest

import (
	"context"
	"slices"
	"time"

	"github.com/heojeongbo/threepio/driver"
)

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

// deleted has somebody else delete the last message, which does not end the topic.
func (p *pair[M, Req, Res]) deleted() {
	send := p.publisher(p.Retained)
	early := p.subscriber(p.Retained, driver.Reading{})
	receive := p.subscriber(p.Retained, driver.Reading{})
	p.open()
	first, second := p.Message(1), p.Message(2)
	p.send(send, first)
	r := p.start(early)
	p.has("a subscriber", r, first, "before it was deleted")

	p.unlabelled(func() { p.Delete(p.t, p.a, p.b) })
	if !p.await(r.deleted.Load) {
		p.t.Fatalf("a subscriber did not hear within %v that the last message was deleted%s", p.Patience, r.why())
	}
	nothing := func(r *recorder[M]) { p.expect(r, nil) }
	nothing(r) // it forgets what it had when it hears that
	p.late(receive, nothing)

	p.send(send, second)
	p.has("the subscriber from before", r, second, "after the one before was deleted")
	p.late(receive, func(r *recorder[M]) { p.has("a late subscriber", r, second, "after the one before was deleted") })
}

func (p *pair[M, Req, Res]) refusesRetained() {
	ep := p.Topic
	ep.Retained = true
	_, err := driver.DeclarePublisher(p.a, ep)
	p.unsupported(err, "publishing", ep)
	p.refusesToRead(ep)
}

// closedUnsent closes a driver that was given a last message without a connection. As it has
// taken that, somebody is to hear of it: whoever has subscribed, or whoever closes the driver.
func (p *pair[M, Req, Res]) closedUnsent() {
	send := p.publisher(p.Retained)
	receive := p.subscriber(p.Retained, driver.Reading{})
	p.open()
	r := p.start(receive)
	p.connect(send, r)

	mend := p.interrupt()
	want := p.Message(1)
	p.send(send, want)
	lost := p.leave(&p.a)
	mend()
	if lost == nil {
		p.has("a subscriber", r, want, "before the driver closed and said nothing")
	}
}

// everyMessage is order for a retained topic, whose readers can ask for every message too.
func (p *pair[M, Req, Res]) everyMessage() {
	send := p.publisher(p.Retained)
	receive := p.subscriber(p.Retained, driver.Reading{})
	p.open()
	h := p.follow(receive)
	p.reaches("the retained topic", send, h)
	p.sendAll(send)
	p.hears("who asked for every message of a retained topic", h, all())
}

// twoRetained has two topics, for a driver that keeps one message.
func (p *pair[M, Req, Res]) twoRetained() {
	ep := another(p.Retained)
	send2, err := driver.DeclarePublisher(p.a, ep)
	if err != nil {
		p.t.Skipf("the driver knows no %q: %v", ep.Name, err)
	}
	send := p.publisher(p.Retained)
	receive, receive2 := p.subscriber(p.Retained, driver.Reading{}), p.subscriber(ep, driver.Reading{})
	p.open()
	p.send(send, p.Message(1))
	p.send(send2, p.Message(2))
	time.Sleep(p.Settle)
	h, h2 := p.follow(receive), p.follow(receive2)
	p.hears("a late subscriber to one of two retained topics", h, []int{1})
	p.hears("a late subscriber to the other one", h2, []int{2})
	if p.Interrupt == nil {
		return
	}
	mend := p.interrupt()
	time.Sleep(p.Settle)
	for i := range 4 {
		p.send(send, p.Message(3+i))
	}
	p.send(send2, p.Message(7))
	mend()
	last := func(who string, h *history[M], want int) {
		p.t.Helper()
		p.await(func() bool { return h.newest() == want })
		time.Sleep(p.Settle) // for one that comes after it
		if got := h.messages(); h.newest() != want {
			p.t.Fatalf("%d was the last message while there was no connection, and %s received %v", want, who, got)
		}
	}
	last("a subscriber to one of two retained topics", h, 6)
	last("a subscriber to the other one", h2, 7)
}

// joins subscribes just before messages are sent, again and again. The last message until then is none of
// those.
func (p *pair[M, Req, Res]) joins() {
	const last, old = messages - 1, messages
	send := p.publisher(p.Retained)
	early, receive := p.subscriber(p.Retained, driver.Reading{}), p.subscriber(p.Retained, driver.Reading{})
	p.open()
	there := p.follow(early)
	for round := range 5 {
		p.send(send, p.Message(old))
		p.await(func() bool { return there.newest() == old })
		h := p.history()
		stop := p.receive(receive, h)
		for i := range last {
			p.send(send, p.Message(i+1))
			time.Sleep(p.Settle / last * time.Duration(round%2)) // or all are gone before it is subscribed
		}
		p.await(func() bool { return h.newest() == last })
		time.Sleep(p.Settle)
		p.must(p.returns("stop", stop), "stop receiving")
		got := h.messages()
		if len(got) > 0 && got[0] == old {
			got = got[1:]
		}
		if h.newest() != last || !slices.IsSorted(got) {
			p.t.Fatalf("message %d was the last as somebody subscribed, and 1 to %d were sent after that. They arrived as %v", old, last, h.messages())
		}
	}
}

// keptUnderItsName has the last message come to somebody who is there, and to somebody who comes later.
func (p *pair[M, Req, Res]) keptUnderItsName() {
	send := p.publisher(p.Retained)
	early, receive := p.subscriber(p.Retained, driver.Reading{}), p.subscriber(p.Retained, driver.Reading{})
	p.open()
	there := p.follow(early)
	p.reaches("the retained topic", send, there)
	p.send(send, p.Message(1))
	p.await(func() bool { return there.newest() == 1 })
	late := p.follow(receive)
	p.await(func() bool { return late.newest() == 1 })
	want := event{"message", p.Retained.Name, 1}
	for who, h := range map[string]*history[M]{"who was there": there, "a late subscriber": late} {
		if !slices.Contains(h.all(), want) {
			p.t.Fatalf("message 1 was sent to %q, and %s received %v", p.Retained.Name, who, h.all())
		}
	}
}

// lastRetained asks somebody who is there. Whether a last message outlives the program that has sent it is
// up to the transport.
func (p *pair[M, Req, Res]) lastRetained() {
	send := p.publisher(p.Retained)
	receive := p.subscriber(p.Retained, driver.Reading{})
	p.open()
	r := p.start(receive)
	p.connect(send, r)
	sent := p.sendAll(send)
	p.must(p.leave(&p.a), "there is a connection, and Close")
	p.has("a subscriber", r, sent[len(sent)-1], "just before the driver closed and said nothing")
}

// retainedIsSenders changes a message as soon as Send has returned, which the driver may keep, and send
// again.
func (p *pair[M, Req, Res]) retainedIsSenders() {
	send := p.publisher(p.Retained)
	receive := p.subscriber(p.Retained, driver.Reading{})
	p.open()
	m := p.Message(1)
	p.send(send, m)
	*m = *p.Message(2)
	hears := func(when string) {
		p.t.Helper()
		p.late(receive, func(r *recorder[M]) {
			p.await(func() bool { return r.newest() != nil })
			time.Sleep(p.Settle)
			p.has("a late subscriber", r, p.Message(1), when)
		})
	}
	hears("and changed by the sender once Send had returned")
	if p.Interrupt == nil {
		return
	}
	mend := p.interrupt()
	time.Sleep(p.Settle)
	mend()
	time.Sleep(p.Settle)
	hears("before the connection was lost, and changed by the sender once Send had returned")
}

// allHearOfIt has three subscriptions of one program, for a driver that tells the first.
func (p *pair[M, Req, Res]) allHearOfIt() {
	send := p.publisher(p.Retained)
	var receives []driver.Receive
	for range 3 {
		receives = append(receives, p.subscriber(p.Retained, driver.Reading{}))
	}
	p.open()
	p.send(send, p.Message(1))
	var hs []*history[M]
	for _, receive := range receives {
		h := p.follow(receive)
		p.await(func() bool { return h.newest() == 1 })
		hs = append(hs, h)
	}
	p.unlabelled(func() { p.Delete(p.t, p.a, p.b) })
	want := event{"deleted", p.Retained.Name, -1}
	for i, h := range hs {
		if !p.await(func() bool { return slices.Contains(h.all(), want) }) {
			p.t.Fatalf("the last message of %q was deleted, and subscription %d of %d in one program did not hear that within %v. It received %v",
				p.Retained.Name, i+1, len(hs), p.Patience, h.all())
		}
	}
}

// retainedByPattern subscribes by a pattern when the message has been sent. A driver may refuse to look for
// what is kept.
func (p *pair[M, Req, Res]) retainedByPattern() {
	ep := p.Retained
	ep.Name = anyFirst(p.Retained.Name)
	receive, err := driver.DeclareSubscriber(p.b, ep, driver.Reading{})
	if err != nil {
		p.unsupported(err, "subscribing to", ep)
		return
	}
	send := p.publisher(p.Retained)
	p.open()
	p.send(send, p.Message(1))
	time.Sleep(p.Settle)
	h := p.follow(receive)
	want := event{"message", p.Retained.Name, 1}
	if !p.await(func() bool { return slices.Contains(h.all(), want) }) {
		p.t.Fatalf("message 1 is the last one of %q. The driver accepts the pattern %q, and who subscribes to it received %v within %v",
			p.Retained.Name, ep.Name, h.all(), p.Patience)
	}
}
