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
			return fmt.Errorf("%w: encode the message: %w", driver.ErrNotSent, err)
		}
		// It cannot fail: a string and valid JSON.
		data, _ := json.Marshal(packet{Topic: ep.Name, Message: message})
		return d.write(ctx, data)
	}, nil
}
```

`ErrNotSent` is a promise that nobody gets the message, now or later, which
entitles the program to send again. One that could not be encoded certainly did
not leave.

A `Send` gives up when `ctx` ends, whatever it waits for. The node ends every `ctx` as it
closes, and then waits for each `Send` to return, so one that does not would keep the
program from ending. A write to a socket knows nothing of a `ctx`, only of a deadline:

```go
func (d *udp) write(ctx context.Context, data []byte) error {
	select {
	case d.writing <- struct{}{}:
		defer func() { <-d.writing }()
	case <-ctx.Done():
		return fmt.Errorf("%w: %w", driver.ErrNotSent, ctx.Err())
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
		return fmt.Errorf("%w: %w", driver.ErrNotSent, cmp.Or(ctx.Err(), err))
	}
	return err
}
```

The deadline is that of the socket, and not of one write. So they take turns, and each
clears what its `ctx` has left behind. Otherwise one that is given up would take others
along that nobody has given up.

A write that failed for any other reason may have left or not, so its error is passed
on as it is.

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
the program. `driver.Match` compares names, and since every datagram comes past
here, patterns cost nothing. A driver that has to look for matching topics does
so on its own, for as long as somebody is subscribed. One that cannot refuses a
name for which `driver.IsPattern` holds.

## Answer requests

UDP has no procedures, so this is from package [`memory`](../memory/memory.go). A
request goes to the `driver.Handler` that was declared for its procedure, along
with the function that answers it:

```go
s.conn.calls.Go(func() {
	req := driver.Encoded{Topic: procedure, Data: data, Codec: n.codec}
	s.h.Handle(context.Background(), req, func(_ context.Context, res any, err error) error {
		if err != nil {
			return reply(refusal(err))
		}
		encoded, err := n.codec.Marshal(res)
		if err != nil {
			return errors.Join(fmt.Errorf("encode the response: %w", err), reply(refusal(err)))
		}
		return reply(answer{data: encoded})
	})
	clear(data)
})
```

Here `reply` hands the answer to whoever waits for it, or returns that there is no
connection.

`Handle` returns once the request has been answered, which can take the program a
while. So it gets a goroutine of its own, and `Close` waits for all of those.

The answer is sent from inside, rather than returned, because sending it is part
of the work. The package closes a driver only when the last one is out, and tells
the program of one that did not get out, which nobody else would.

Where the transport has no way to tell the caller of an error, send nothing: the
caller gives up by itself. Do not send it an empty response, which looks like an
answer.

A response that cannot be encoded is such an error as well. The request has been acted
on by then, so it is a refusal, and never `ErrNotSent`.

## Open and close

```go
func (d *udp) Open(context.Context) error {
	d.reading.Go(d.read)
	return nil
}

func (d *udp) Close() error {
	err := d.conn.Close() // which ends read
	d.reading.Wait()
	return err
}
```

`Close` waits for what `Open` started, and works without it. By then the package
has stopped every subscription and waited for every call and every answer, so
there is nothing else to take care of.

A client library that sends in the background has: what it has taken may not have
left when `Close` is called. Most of them have a flush or a drain for that.

## Lose the connection

A transport with connections has more to do. `Open` fails only for what waiting does
not mend. A peer that is not there yet is no such thing, and neither is one that goes
away later: the driver goes on connecting by itself, and the subscriptions that were
made stay made. What is sent while there is no connection fails with `ErrNotSent`.

The last message of a retained topic is the exception. Often it is the only one,
sent as the program starts. So `Send` takes it, and the driver keeps it and begins
every connection with it, since the broker may have been started again and know
nothing any more.

A program that only waits hears nothing of all this, unless the driver says so: with
`Fail`, to every sink and handler, when it notices that the connection is lost, and
with `Recover` when it is back. That is once the broker has confirmed the
subscription. The connection is there a moment sooner, and what is sent in between
reaches nobody.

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
drivertest.Suite[reading, struct{}, struct{}]{
	Pair: func(t testing.TB) (a, b driver.Driver) {
		x, y = newSocket(listen(t)), newSocket(listen(t))
		return udp.New(x, y.LocalAddr()), udp.New(y, x.LocalAddr())
	},
	Topic:   driver.Endpoint(temperature),
	Pattern: driver.Endpoint{Name: "{where}/temperature"},
	Message: func(i int) *reading { return &reading{Celsius: float64(i)} },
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

`Interrupt` breaks the connection, such as by restarting the broker, and checks what no
ordinary test gets to: that programs start and end without a connection, that a
subscription and the last message of a retained topic outlive it, that nothing is
handled twice, or late, and that a program which is told of the loss is told of the end
of it. UDP has no connection. What it has is a buffer that can be full, and a write
that waits for room. So the sockets of the test have one too, which `Interrupt` fills.

These are the mistakes it finds most easily, because they are the easy ones to
make:

- Reporting a timeout as `ErrNotSent`. The other side may be at it.
- Leaving on what the client library does for a lost connection. Many keep what
  is sent meanwhile, unless they are told not to, and send it when the connection
  is back: a request from an hour ago, whose caller has long been told that it
  failed.
- Waiting in `Send` until the connection is back or there is room, whatever the context
  says. The program stands still meanwhile, or cannot even close, and what leaves in the
  end is old.
- Looking at the context only as `Call` begins and while it waits for the answer.
  Encoding takes its time too, and what was given up by then is not to be sent.
- Returning `context.Cause(ctx)` where `ctx.Err()` is asked for. The cause is the
  program's, and can be the `ErrNotSent` of another request.
- Waiting for a connection in `Open`. Two programs that wait for each other never
  start.
- Calling `Recover` when the client library says that it is connected, and not when
  the broker has confirmed the subscription.
- Disconnecting while the last message, or the last answer, is still on its way
  through the client library.
- Numbering the requests from 1 again in every run. The answer to one of the last
  run then passes for that to another of this one, unless each run has answers
  sent to a name of its own.
- Calling the handler on the goroutine that receives, so that one slow request
  stops every message.
- Returning from `stop` while a message is still being delivered.
- Keeping a retained message for the first subscriber only. Who comes back is as
  late as who came late, and so is who joins another: a broker that is asked for
  the topic once, however many read it, sends the message once.
- Acknowledging a request to a broker once it has been handled. If the connection
  is lost before that, the broker delivers it again.
- Leaving a goroutine running after `Close`.

## How others call it

| | A topic | `Retained` | A procedure |
|---|---|---|---|
| MQTT 5 | a topic | a retained message, sent again on every connection. One of no bytes means that the topic is to be forgotten | a request with a response topic and correlation data, at QoS 0, from a shared subscription |
| NATS | a subject | the last message of each subject in a JetStream stream. Without JetStream, refuse it | request and reply, in a queue group |
| ROS 2 | a topic, with a QoS that whoever makes the driver chooses per name | `TRANSIENT_LOCAL`, depth 1 | a service |
| WebSocket | a name in each frame | the server keeps it | an id in each frame, to pair them |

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

A layer changes one thing about the driver behind it, such as to count, to log,
or to forbid. It embeds that driver, says so with `Next`, and implements the
operation it changes:

```go
// readOnly is a layer that takes sending away and says nothing about the rest.
type readOnly struct{ driver.Driver }

var errReadOnly = errors.New("read only")

func (l readOnly) Next() driver.Driver { return l.Driver }

func (readOnly) DeclarePublisher(driver.Endpoint) (driver.Send, error) { return nil, errReadOnly }
```

The operations it does not mention are found behind it, by `driver.Find`. Inside
a layer, use `driver.DeclarePublisher` and the like to reach the next driver,
which look the same way.
