# Writing a driver

A driver connects threepio to one transport. This walks through
[`examples/udp`](../examples/udp/udp.go), which carries topics in UDP datagrams
and is all there is to a small one.

The contract is the documentation of package
[`driver`](../driver/driver.go). It says what a driver can rely on, such as that
nothing is used before `Open` has returned, and what it must do. Read it first:
what follows only shows how it looks.

A driver is called in this order, and in no other:

```mermaid
sequenceDiagram
    participant N as Node
    participant D as your driver
    N->>D: DeclarePublisher(ep) and the like
    D-->>N: a Send, a Receive or a Call, or why not
    N->>D: Open(ctx)
    par all of this at once
        N->>D: the Send, with a message
    and
        N->>D: the Call, with a request
        D-->>N: the answer to it, or an error
    and
        N->>D: the Receive, with a Sink
        D->>N: Deliver(m), for each message
        N->>D: stop
    and
        D->>N: Handle(ctx, req, answer), for each request
        N->>D: answer(ctx, res, err)
    and
        D->>N: Fail(err), when nothing arrives any more
        D->>N: Recover(), when it does again
    end
    N->>D: Close()
```

## Say what the transport can do

`driver.Driver` connects and disconnects. The rest is four small interfaces, and
a driver implements those its transport can honour:

| Interface | For |
|---|---|
| `driver.Publisher` | sending messages on a topic |
| `driver.Subscriber` | receiving the messages of a topic |
| `driver.Caller` | sending requests to a procedure, and matching the answers |
| `driver.Server` | answering the requests to a procedure |

UDP moves datagrams, so ours has topics. Nothing about it pairs an answer with a
request, so it has no procedures, and a program that declares one hears that from
`Open`.

```go
var (
	_ driver.Publisher  = (*udp)(nil)
	_ driver.Subscriber = (*udp)(nil)
)

// New returns a driver that sends to peer and receives on conn, which it closes.
func New(conn net.PacketConn, peer net.Addr) driver.Driver {
	return &udp{
		conn:    conn,
		peer:    peer,
		writing: make(chan struct{}, 1),
		subs:    map[*subscription]struct{}{},
	}
}
```

It is given its socket rather than an address. Whoever makes the driver knows how
to connect, and a test can hand it something else.

What a driver is given in return, a `driver.Sink` for each subscription and a
`driver.Handler` for each procedure, comes from the package. A driver only calls
them.

## Refuse what it cannot honour

An endpoint can ask for more than a transport has. There is nobody between two
UDP sockets who could keep the last message for a late subscriber, so a retained
topic is refused, with an error that wraps `errors.ErrUnsupported`:

```go
var errRetained = fmt.Errorf("nobody keeps the last message of a topic: %w", errors.ErrUnsupported)
```

Accepting it and doing something less is the one thing not to do. The program
would work until the day somebody starts it second.

## Send

`DeclarePublisher` checks the endpoint and returns the function that sends:

```go
func (d *udp) DeclarePublisher(ep driver.Endpoint) (driver.Send, error) {
	if ep.Retained {
		return nil, errRetained
	}
	return func(ctx context.Context, v any) error {
		message, err := driver.JSON.Marshal(v)
		if err != nil {
			return driver.NotSent(fmt.Errorf("encode the message: %w", err))
		}
		// It cannot fail: a string and valid JSON.
		data, _ := json.Marshal(packet{Topic: ep.Name, Message: message})
		return d.write(ctx, data)
	}, nil
}
```

`driver.NotSent` returns an `ErrNotSent` with the reason for it. That is a promise that
nobody gets the message, now or later, which entitles the program to send again. One that
could not be encoded certainly did not leave.

Say so with that function, and not with two `%w`. A message can have code of its own to
encode it, whose error is the program's and can be what became of another request. If
that one was refused, this one was not.

A `Send` gives up when `ctx` ends, whatever it waits for. The node ends every `ctx` as it
closes, and then waits for each `Send` to return, so one that does not would keep the
program from ending. A write to a socket knows nothing of a `ctx`, only of a deadline:

```go
func (d *udp) write(ctx context.Context, data []byte) error {
	select {
	case d.writing <- struct{}{}:
		defer func() { <-d.writing }()
	case <-ctx.Done():
	}
	if err := ctx.Err(); err != nil { // even if it was its turn as well
		return driver.NotSent(err)
	}

	over := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(over)
		_ = d.conn.SetWriteDeadline(time.Now())
	})
	_, err := d.conn.WriteTo(data, d.peer)
	if !stop() {
		<-over
		_ = d.conn.SetWriteDeadline(time.Time{}) // the next one has a ctx of its own
	}
	if errors.Is(err, os.ErrDeadlineExceeded) { // a datagram leaves as a whole or not at all
		return driver.NotSent(cmp.Or(ctx.Err(), err))
	}
	return err
}
```

It looks at `ctx` once more when its turn has come. What was given up while it was
encoded, or while it waited, is not to leave, and a `select` that has the choice takes
either.

The deadline is that of the socket, and not of one write. So they take turns, and each
clears what its `ctx` has left behind. Otherwise one that is given up would take others
along that nobody has given up.

A write that failed for any other reason may have left or not, so its error is passed
on as it is.

A client library that has one connection for everybody knows no deadline either, and one
that ended a write in the middle would have to end the connection. So leave the write to
a goroutine, and wait for that or for `ctx`. Whoever comes next waits until it is done,
and so overtakes nothing. Such a library also writes something of its own now and then, and
what has to wait for that can be given up meanwhile. So wait until the connection is free, look
at `ctx`, and only then hand over the message.
[`mqttdriver`](../examples/brokers/mqttdriver/mqtt.go) and
[`natsdriver`](../examples/brokers/natsdriver/nats.go) do that in `publish`.

## Receive

`DeclareSubscriber` returns the function that starts, which returns the one that
stops:

```go
return func(s driver.Sink) (stop func() error, err error) {
	sub := &subscription{topic: ep.Name, sink: s}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.subs[sub] = struct{}{}
	return func() error {
		d.mu.Lock()
		defer d.mu.Unlock()
		delete(d.subs, sub)
		return nil
	}, nil
}, nil
```

Two things are promised about the sink: it is called by one goroutine at a time,
and never once `stop` has returned. Here one lock does both, because it is held
while a message is delivered:

```go
d.mu.Lock()
defer d.mu.Unlock()
for sub := range d.subs {
	switch {
	case err != nil:
		sub.sink.Fail(err)
	case driver.Match(sub.topic, p.Topic):
		sub.sink.Deliver(driver.Encoded{Topic: p.Topic, Data: p.Message, Codec: driver.JSON})
	}
}
```

That is safe because `Deliver` returns quickly: it decodes, and never waits for
the program. But quickly can be a millisecond, and more messages than one may be waiting. If
other topics, requests or answers come in by the same goroutine, let a queue for each
subscription take that, and a goroutine for whoever has something in theirs. Give the queue a
limit, because a sink that takes longer than its messages take to come never catches up. It
loses some then, which is no mistake of the driver, unless the last message of a retained topic is
among them.

Decoding can run code of the program, though. It is
[not supposed to](../README.md#whose-a-message-is) send or call anything there, but one
day somebody will, and then this lock is held. So nothing that sends waits for it here. In
a driver where it has to, it gives up when its `ctx` ends, like whoever waits for a write.

`driver.Match` compares names, and since every datagram comes past here, patterns cost
nothing. A driver that has to look for matching topics does so on its own, for as long as
somebody is subscribed. One that cannot refuses a name for which `driver.IsPattern` holds.

Whether a program that sends on a topic and reads it as well hears itself is up to the transport.

## Answer requests

UDP has no procedures, so this is from package [`memory`](../memory/memory.go). A
request goes to the `driver.Handler` that was declared for its procedure, along
with the function that answers it:

```go
s.conn.calls.Go(func() {
	req := driver.Encoded{Topic: procedure, Data: data, Codec: n.codec}
	s.h.Handle(context.Background(), req, func(ctx context.Context, res any, err error) error {
		if err != nil {
			return reply(ctx, refusal(err))
		}
		encoded, err := n.codec.Marshal(res)
		if err != nil {
			return errors.Join(fmt.Errorf("encode the response: %w", err), reply(ctx, refusal(err)))
		}
		return reply(ctx, answer{data: encoded})
	})
	clear(data)
})
```

Here `reply` hands the answer to whoever waits for it, or returns why not: that there is
no connection, or that `ctx` has ended. It asks right before it does, as a `Send` does,
because encoding a response takes its time as well. This `ctx` ends once the node closes and
the handler has returned a second ago, and it is the only limit there is to how long an
answer keeps it.

`Handle` returns once the request has been answered, which can take the program a
while. So it gets a goroutine of its own, and `Close` waits for all of those.

The answer is sent from inside, rather than returned, because sending it is part
of the work. The package closes a driver only when the last one is out, and tells
the program of one that did not get out, which nobody else would. A request that comes in
once the node closes is refused, and that can take place while the driver does.

Where the transport has no way to tell the caller of an error, send nothing: the
caller gives up by itself. Do not send it an empty response, which looks like an
answer.

A response that cannot be encoded is such an error as well. The request has been acted
on by then, so it is a refusal, and never `ErrNotSent`.

To a broker, a request is a message like any other, and a procedure has the same kind of
name as a topic. If both are called `greenhouse/valve`, every message on the topic is an
order to whoever serves the procedure. So have requests and answers travel under names of
their own, such as `requests/greenhouse/valve`, and refuse a topic that is called like
that. A pattern matches them all the same, so leave them out there. And take nothing for a
request that does not say where its answer goes: whoever sent it asks for none.
[`mqttdriver`](../examples/brokers/mqttdriver/mqtt.go) and
[`natsdriver`](../examples/brokers/natsdriver/nats.go) do so.

If several programs serve a procedure, and the transport hands each request to one of them, it
goes on choosing one that is about to close until it hears of that. The package refuses what
comes to it meanwhile, although another one could take it. So have `Close` withdraw the
procedures before anything else, and answer what has come by then.

## Call

A `Call` looks at `ctx` once more right before the request leaves, as a `Send` does. Only it asks
`driver.Leaving` for that:

```go
func (n *Network) passes(ctx context.Context) error {
	if err := driver.Leaving(ctx); err != nil {
		return driver.NotSent(err)
	}
	if n.cuts > 0 {
		return errCut
	}
	return nil
}
```

Some requests cannot be taken back once they have left, such as one that switches a machine off.
Whoever makes one with `Client.CallThrough` can give it up until then. After that they want to
know what became of it, even if they have gone meanwhile. When that is only the driver knows. So
once `Leaving` has returned nil, whoever asked does not end `ctx` any more. The timeout of the
client still does, and so does the node as it closes. For every other request `Leaving` is no more
than `ctx.Err()`.

If the transport can tell that nobody serves the procedure, say so at once, with
`driver.NotSent(driver.ErrUnserved)`. Say it of nothing else that keeps a request from leaving: a
program may take it that the other side has no such procedure, and go on without.

Then wait for the answer, and return it as it came:

```go
select {
case a := <-answer:
	return n.answered(ep, a)
case <-ctx.Done():
}
select {
case a := <-answer: // which came first, or at the same time
	return n.answered(ep, a)
default:
	return nil, ctx.Err()
}
```

A `select` that finds both takes either. That is what the second one is for: an answer that is
there says more than that the time was up.

A driver decodes nothing that arrives, be it a message, a request or an answer. The
package does, and so knows an answer it cannot read from a request that nobody got.

## Open and close

```go
func (d *udp) Open(context.Context) error {
	// The socket has kept what was sent before the program was there to take it.
	_ = d.conn.SetReadDeadline(time.Now().Add(10 * time.Millisecond))
	for buf := make([]byte, largest); ; {
		if _, _, err := d.conn.ReadFrom(buf); err != nil {
			break
		}
	}
	_ = d.conn.SetReadDeadline(time.Time{})
	d.reading.Go(d.read)
	return nil
}

func (d *udp) Close() error {
	err := d.conn.Close() // which ends read
	d.reading.Wait()
	return err
}
```

`Open` waits for nobody here and is done in a hundredth of a second, so it does not look at its
context. The package does, before and after. What it throws away was sent when nobody was there,
and a message of a topic that is not retained is only for whoever is.

`Close` waits for what `Open` started, and works without it. By then the package
has stopped every subscription and waited for every call and every answer, so
there is nothing else to take care of.

A client library that sends in the background has: what it has taken may not have
left when `Close` is called. Most of them have a flush or a drain for that. On a network that
stands still that never ends, so give it some seconds and no more. If it has not ended by then, or
the connection does instead, have `Close` return an error that says so, unless nothing was sent.
`Send` has returned nil long ago, and nobody else can.

## Lose the connection

A transport with connections has more to do. `Open` fails only for what waiting does
not mend. A peer that is not there yet is no such thing, and neither is one that goes
away later: the driver goes on connecting by itself, and the subscriptions that were
made stay made. What is sent while there is no connection fails with `ErrNotSent`. At once is
best, since the program knows what to do then. A client library that can only wait may do so until
`ctx` ends.

The last message of a retained topic is the exception. Often it is the only one,
sent as the program starts. So `Send` takes it, and the driver keeps it and begins
every connection with it, since the broker may have been started again and know
nothing any more. If the driver closes before there has been one, no broker has got it, and
that is an error of `Close` as well.

Others may have a broker delete that message. If the transport says so, deliver
`driver.Deleted` to whoever receives the topic as a retained one, where in the order of the
messages it belongs, and no longer give the message to those who come later. MQTT has a
retained message of no bytes for that:

```go
gone := t.last != nil && m.Retain && len(m.Payload) == 0
if gone { // since that is how MQTT says that the last one is to be forgotten
	msg = driver.Deleted{Topic: m.Topic}
}
```

An ordinary message can be of no bytes as well. So look up how the transport tells the two apart,
and whether it has to be asked to.

Whoever has sent the message is not told, and its driver begins the next connection with it all the
same. Then everybody has it again, as with the one for MQTT here. If the transport can tell that
driver as well, have it forget the message.

If a client library connects again by itself, look up what it does with what it was writing
when the network broke. One that drops it and goes on may drop a subscription, and nobody hears
of that. If so, have it make one connection and no more, and make the next one yourself.

A network can also stand still, and nobody is told. So ask the broker now and then whether it
is there, and end the connection once nothing has come from it for a while. That need not be the
answer: on a slow network it comes behind all that the broker has sent before, and the question
behind all that the driver has. So take whatever comes in for one, wait as much longer as the
network holds up what the driver writes, and have the system keep little of that, since nobody is
told how long it waits there. Otherwise a large message ends the connection, and if it is
retained, the next one begins with it.

A program that only waits hears nothing of all this, unless the driver says so: with
`Fail`, to every sink and handler, when it notices that the connection is lost, and
with `Recover` when it is back. That is once the broker has confirmed the
subscription. The connection is there a moment sooner, and what is sent in between
reaches nobody.

A subscription that starts later is told as well: with `Fail` while there is no connection,
and with `Recover` once it is in place. The one before it may have ended while it failed. To
the program the topic fails until it hears otherwise, and without this it would hear so from
the next message, whenever that comes.

A broker can also take the connection and refuse one subscription, since the program may not
read that. Then `Fail` is for this one alone, and it hears no `Recover` until the broker
takes it, on this connection or on a later one. Look up how the client library says so: some
return no error to whoever subscribes, and tell a callback of the whole connection, later.

The network in memory has no connection to lose, but behaves as if it had when a test
asks for that. So this is what it comes to, once for each subscription:

```go
func (n *Network) connect(s *subscription) {
	s.sink.Recover()
	if s.ep.Retained {
		for _, topic := range slices.Sorted(maps.Keys(n.kept)) {
			n.deliver(s, topic, n.kept[topic])
		}
	}
}
```

## Check it

`drivertest` checks what package `driver` asks for. It needs to know how to reach
the driver, and what the transport can do:

```go
drivertest.Suite[sample, struct{}, struct{}]{
	Pair: func(t testing.TB) (a, b driver.Driver) {
		x, y = newSocket(listen(t)), newSocket(listen(t))
		return udp.New(x, y.LocalAddr()), udp.New(y, x.LocalAddr())
	},
	Topic:    driver.Endpoint(temperature),
	Pattern:  driver.Endpoint{Name: "{where}/temperature"},
	Message:  func(i int) *sample { return &sample{Celsius: float64(i)} },
	Encoding: codec.Encoding,
	Interrupt: func(testing.TB, driver.Driver, driver.Driver) (mend func()) {
		drainX, drainY := x.fill(), y.fill()
		return func() { drainX(); drainY() }
	},
	Settle: 20 * time.Millisecond,
	// No Retained and no Procedure: it has neither.
}.Run(t)
```

What is left empty is checked to be refused, or skipped where there is nothing to
refuse.

`Encoding` has something happen just as a message is encoded, such as that the program gives it up,
or that it cannot be. `drivertest.Codec` does that for a driver that is given its codec. This one
has only JSON, so here it is the message that says when it is encoded:

```go
// sample is a reading for the suite, which is told by codec when one is encoded.
type sample reading

var codec = drivertest.Codec{Codec: driver.JSON}

func (s sample) MarshalJSON() ([]byte, error) { return codec.Marshal(reading(s)) }
```

`Interrupt` breaks the connection, such as by restarting the broker, and checks what no
ordinary test gets to: that programs start and end without a connection, that a
subscription and the last message of a retained topic outlive it, that nothing is
handled twice, or late, and that a program which is told of the loss is told of the end
of it, even if it was not subscribed just then. UDP has no connection. What it has is a
buffer that can be full, and a write that waits for room. So the sockets of the test have
one too, which `Interrupt` fills.

`Delete` has the last message of the retained topic deleted, by whatever means others have for
that, such as a command of the broker. Without it the suite does not check what becomes of that,
so leave it out only if there is none.

Each of the two programs sends, reads, calls and serves. On some transports it is settled beforehand
who does what, such as in a file that all of them read. Have b serve `Procedure` there, and a the
one with a 2 after its name. If the driver refuses the other way round with
`errors.ErrUnsupported`, the suite leaves that out.

These mistakes are easy to make, and it finds them:

- Reporting a timeout as `ErrNotSent`. The other side may be at it.
- Leaving on what the client library does for a lost connection. Many keep what
  is sent meanwhile, unless they are told not to, and send it when the connection
  is back: a request from an hour ago, whose caller has long been told that it
  failed.
- Waiting in `Send` until the connection is back or there is room, whatever the context
  says. The program stands still meanwhile, or cannot even close, and what leaves in the
  end is old. The suite sees that where `Interrupt` leaves no room. A broker that is
  paused is a test of its own.
- Looking at the context only as `Send` or `Call` begins, or leaving it to a `select`
  that may as well take the other branch. Encoding takes its time too, and what was
  given up by then is not to be sent, nor kept.
- Leaving out the context of an answer. Hardly any ever ends, but that of a program that
  closes does.
- Asking `driver.Leaving` too soon, such as before the request waits for its turn, or not at all.
  In the one case a request leaves that has been given up. In the other nobody hears what became of
  one that could not be taken back.
- Reporting what cannot be encoded as anything but `ErrNotSent`, or answering with nothing if it
  is a response.
- Making one name of two, such as by writing a `/` as something that a name can have in it as well.
  What is sent on one topic then arrives on the other.
- Holding a lock while a message is delivered that `Send` or `Call` waits for, whatever
  the context says. If the program's own decoder looks something up, everything stands
  still for good.
- Returning an answer in a buffer that the next one is read into. It is decoded only
  once `Call` has returned it.
- Handing an answer over on a channel without room for it. If the call has just been given
  up nobody takes it, and whoever hands it over waits for good, with everybody else's.
- Returning `context.Cause(ctx)` where `ctx.Err()` is asked for. The cause is the
  program's, and can be the `ErrNotSent` of another request.
- Waiting for a connection in `Open`. Two programs that wait for each other never
  start.
- Calling `Recover` when the client library says that it is connected, and not when
  the broker has confirmed the subscription. Or calling it for the subscriptions that
  there are at that moment, and for none that starts after it. One that starts while there
  is no connection has to hear that as well, by `Fail`.
- Having a procedure go by its plain name on a transport where a topic can have the same.
  Every message on that topic is then a request.
- Disconnecting while the last message, or the last answer, is still on its way
  through the client library.
- Returning nil from `Close` with the last message of a retained topic that has yet to leave.
  Whoever has sent it takes it for sent.
- Taking it for a message, and one that cannot be decoded, when a broker says that the last one of
  a topic was deleted. Or leaving it out: what was true then goes on being so for whoever has read
  it, and for nobody else.
- Comparing names with a pattern that the broker has compared already. A program that
  reads a topic by its name as well is sent each message twice, once for each, and then
  hands both on to both.
- Calling the handler on the goroutine that receives, so that one slow request
  stops every message. Or having so many goroutines for them and no more, so that as many slow
  ones stop every other.
- Returning from `stop` while a message is still being delivered.
- Keeping a retained message for the first subscriber only. Who comes back is as
  late as who came late, and so is who joins another: a broker that is asked for
  the topic once, however many read it, sends the message once.
- Acknowledging a request to a broker once it has been handled. If the connection
  is lost before that, the broker delivers it again.
- Leaving a goroutine running after `Close`.

These are as easy to make, and it does not find them. A driver that could make one needs a
test of its own for that:

- Calling `Recover`, when the broker answers, for whoever is subscribed by then. It was
  asked for those who were there when it was asked, and may not have heard of the others
  yet. That takes many who come and go while the connection does, such as in
  [`recover_test.go`](../examples/brokers/recover_test.go).
- Calling `Recover` for one that the broker refuses, because the connection is back. NATS
  lets a program know that only by the error handler of the connection, and that may run after
  the answer that is to confirm the subscriptions. That takes a broker that refuses
  something, such as in [`refused_test.go`](../examples/brokers/refused_test.go).
- Numbering the requests from 1 again in every run. The answer to one of the last
  run then passes for that to another of this one, unless each run has answers
  sent to a name of its own.
- Handing on a request long after it was sent. What has left by the time that the network stands
  still, or the program that serves it, arrives once that goes on, and whoever asked has given up
  long ago. The drivers here do that as well. If the clocks of the two programs can be relied on,
  send along when `ctx` ends, and drop what comes later.
- Keeping the last message of a retained topic for those who join others, and never letting
  go of it. Once the last of them has left it is old, and takes up room.
- Leaving it to a client library to subscribe again. It takes a network that breaks just as it
  writes, such as in [`link_test.go`](../examples/brokers/natsdriver/link_test.go), to see that
  one of them never hears anything any more, and is said to work.
- Having a message overtake a subscription that the program has begun before it, since each has
  a goroutine of its own. Whoever then calls something may not hear what comes of that. Try it
  without the race detector as well, which can be slow enough to hide it.
- Sending a request before the broker has confirmed the subscription that the answer comes in by.
  If it refuses that, somebody acts on the request and the caller never hears of it. Until then
  such a call is `ErrNotSent`.
- Sending what was given up behind something that the client library writes by itself, such as
  to ask whether the broker is there. That takes a network that stands still just then.
- Ending a connection while something comes in. The system may then throw away what it has yet
  to send. Have the broker answer once more before that, since it has read by then what came
  first.
- Leaving what was written on a connection to the system once that is over. It goes on trying to
  send it for a minute or more, and then it can arrive after what was sent on the next one. So have
  it drop that with `SetLinger(0)` when you give up a connection, or have waited for long enough in
  `Close`. That takes a network that is gone for a while with nobody told, and a program that goes
  on sending, or is started again.
- Ending a connection as soon as something cannot be written. The broker may have said why before it
  ended it, and nobody has read that yet.
- Connecting again at once if the last connection was a short one. Two programs that go by the
  same name end each other's, as fast as they can.
- Giving up a connection since the broker does not answer in time, although the network is only
  slow. That takes one that carries 100 KB a second, and a message of some megabytes in each
  direction. Count from when something has come, and not from when the client library reads on: that
  may wait until something large has left.
- Giving up a connection since the program itself has stood still, as on a virtual machine that was
  paused. The broker has said nothing for all that time, but nobody has asked it. That takes a program
  that is stopped for longer than the driver waits for an answer, and then goes on.
- Taking it that whatever is written leaves, since something comes in. A network can carry one way
  only, and then each `Send` waits until its context ends, for good. So count for what is being
  written by itself. That takes a connection that takes nothing any more, and still brings something.
- Saying that something has been deleted only to those who keep up. Whoever falls behind so far that
  something is dropped still has to hear that, if they have been told of the message.
- Having what a handler of the program is to hear wait without a limit, such as that the server
  refuses a message. If it takes its time with one, there can be thousands until it is done.
- Counting on a deadline of a connection that the program makes. One by way of SSH knows none,
  and says so in an error that is easy to miss. Nor does a `Read` on it end once it is closed, for
  as long as the network stands still.
- Beginning each connection with a retained message that the broker ends it for. It may be too
  large, or on a topic that the program may not send to.
- Taking it that the last message of each topic comes, since the broker has confirmed the
  subscriptions. Mosquitto can hold one back while another one is on its way. That takes one that is
  larger than what the system keeps, such as in
  [`brokers_test.go`](../examples/brokers/brokers_test.go).
- Having one goroutine tell everybody that the connection is lost, or is back. Whoever takes
  their time with that, or with a message, then holds up all the others. So does a callback of
  the client library that is the program's own.
- Telling somebody who takes their time of each connection that was lost meanwhile. What they
  hear is past, and ever older. Drop what is over.
- Leaving it to the client library how much it queues of what arrives. If a message takes
  longer to decode than the next one takes to come, the queue grows to whatever the library
  has for that, such as 64 MB. Each of them passes for new when it is delivered.

## How others call it

| | A topic | `Retained` | A procedure |
|---|---|---|---|
| MQTT 5 | a topic | a retained message, sent again on every connection. One of no bytes deletes it, and whoever has asked for Retain As Published can tell that from any other | a request with a response topic and correlation data, at QoS 0, from a shared subscription |
| NATS | a subject | the last message of each subject in a JetStream stream. Without JetStream, refuse it | request and reply, in a queue group |
| ROS 2 | a topic, with a QoS that whoever makes the driver chooses per name | `TRANSIENT_LOCAL`, depth 1 | a service |
| WebSocket | a name in each frame | the server keeps it | an id in each frame, to pair them |

The first two are written out in [`examples/brokers`](../examples/brokers/README.md),
with what it took and where it ends.

A shared subscription, or a queue group, has a broker give each request to one of
the programs that serve it. With an ordinary subscription all of them would act
on it.

Settings that only one transport has, such as a QoS or a stream's name, belong to
its driver. Hand them to its constructor, as a function of the endpoint if they
differ by name. They do not belong in the contract, which the program shares with
every transport.

**A transport that is polled** has `driver.Reading` for how often. Poll that often,
take what has queued up, and see to it that the last message still arrives when
nothing follows it.

**A transport that carries typed messages** implements `driver.Message` itself, and
has its `Decode` check the type it is given. One that carries bytes uses
`driver.Encoded` with a `driver.Codec`.

**A connection that is expensive** can be shared. Give each program, or each of the
peers one program deals with, a driver of its own on the same connection, as
`memory.Network` does with `Driver`. Closing one then ends its part and leaves
the connection to the others.

## A layer in front of a driver

A layer changes one thing about the driver behind it, such as to count, to log or to
trace. It embeds that driver, says so with `Next`, and implements the operation it
changes. [EXTENSIBILITY.md](EXTENSIBILITY.md#how-it-was-kept-at-that) has all of one that
counts what is sent.

The operations it does not mention are found behind it, by `driver.Find`. Inside
a layer, use `driver.DeclarePublisher` and the like to reach the next driver,
which look the same way.

One that gives up on a call sooner than the program would returns `threepio.ErrNoAnswer`,
which says that the request may have been acted on.

What a layer does not mention goes past it, and so will what is added to package `driver`
after it was written. That is what one wants of a layer that counts, and not of one that is
there to keep something from happening: if it takes `Publisher` away, a program can still
call, which can change as much on the other side. So leave out `Next`. Then what is not
mentioned is refused:

```go
// readOnly lets a program receive, and nothing else. It has no Next, so whatever else is
// behind it is refused, and so will be what package driver has yet to get.
type readOnly struct{ driver.Driver }

func (l readOnly) DeclareSubscriber(ep driver.Endpoint, r driver.Reading) (driver.Receive, error) {
	return driver.DeclareSubscriber(l.Driver, ep, r)
}
```
