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
| `driver.Caller` | sending requests to a service, and matching the answers |
| `driver.Server` | answering the requests to a service |

UDP moves datagrams, so ours has topics. Nothing about it pairs an answer with a
request, so it has no services, and a program that declares one hears that from
`Open`.

```go
var (
	_ driver.Publisher  = (*udp)(nil)
	_ driver.Subscriber = (*udp)(nil)
)

// New returns a driver that sends to peer and receives on conn, which it closes.
func New(conn net.PacketConn, peer net.Addr) driver.Driver {
	return &udp{conn: conn, peer: peer, subs: map[*subscription]struct{}{}}
}
```

It is given its socket rather than an address. Whoever makes the driver knows how
to connect, and a test can hand it something else.

What a driver is given in return, a `driver.Sink` for each subscription and a
`driver.Handler` for each service, comes from the package. A driver only calls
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
	return func(_ context.Context, v any) error {
		message, err := driver.JSON.Marshal(v)
		if err != nil {
			return fmt.Errorf("%w: encode the message: %w", driver.ErrNotSent, err)
		}
		// It cannot fail: a string and valid JSON.
		data, _ := json.Marshal(packet{Topic: ep.Name, Message: message})
		_, err = d.conn.WriteTo(data, d.peer)
		return err
	}, nil
}
```

`ErrNotSent` is a promise that nobody gets the message, now or later, which
entitles the program to send again. One that could not be encoded certainly did
not leave. A failed write is not as clear, so its error is passed on as it is.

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

UDP has no services, so this is from package [`memory`](../memory/memory.go). A
request goes to the `driver.Handler` that was declared for its service, along
with the function that answers it:

```go
s.conn.calls.Go(func() {
	req := driver.Encoded{Topic: service, Data: data, Codec: n.codec}
	s.h.Handle(context.Background(), req, func(_ context.Context, res any, err error) error {
		if err != nil {
			c <- refusal(err)
			return nil
		}
		encoded, err := n.codec.Marshal(res)
		if err != nil {
			c <- refusal(err)
			return fmt.Errorf("encode the response: %w", err)
		}
		c <- answer{data: encoded}
		return nil
	})
	clear(data)
})
```

`Handle` returns once the request has been answered, which can take the program a
while. So it gets a goroutine of its own, and `Close` waits for all of those.

The answer is sent from inside, rather than returned, because sending it is part
of the work. The package closes a driver only when the last one is out, and tells
the program of one that did not get out, which nobody else would.

Where the transport has no way to tell the caller of an error, send nothing: the
caller gives up by itself. Do not send it an empty response, which looks like an
answer.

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

A transport with connections has more to do here. `Open` fails only for what
waiting does not mend. A peer that is not there yet is no such thing, and neither
is one that goes away later: the driver goes on connecting by itself, and the
subscriptions that were made stay made. What is sent while there is no connection
fails with `ErrNotSent`, and the driver reports the loss with `Sink.Fail` and
`Handler.Fail`, since a program that only waits hears of it in no other way.

The last message of a retained topic is the exception. Often it is the only one,
sent as the program starts. So `Send` takes it, and the driver keeps it and begins
every connection with it, since the broker may have been started again and know
nothing any more.

## Check it

`drivertest` checks what package `driver` asks for. It needs to know how to reach
the driver, and what the transport can do:

```go
drivertest.Suite[reading, struct{}, struct{}]{
	Pair: func(t testing.TB) (a, b driver.Driver) {
		x, y := listen(t), listen(t)
		return udp.New(x, y.LocalAddr()), udp.New(y, x.LocalAddr())
	},
	Topic:   driver.Endpoint(temperature),
	Pattern: driver.Endpoint{Name: "/{where}/temperature"},
	Message: func(i int) *reading { return &reading{Celsius: float64(i)} },
	Settle:  20 * time.Millisecond,
	// No Retained and no Service: it has neither.
}.Run(t)
```

What is left empty is checked to be refused, or skipped where there is nothing to
refuse. A transport that can lose its connection also sets `Interrupt`, which
checks what no ordinary test gets to: that programs start and end without a
connection, that a subscription and the last message of a retained topic outlive
it, and that nothing is handled twice, or late.

These are the mistakes it finds most easily, because they are the easy ones to
make:

- Reporting a timeout as `ErrNotSent`. The other side may be at it.
- Leaving on what the client library does for a lost connection. Many keep what
  is sent meanwhile, unless they are told not to, and send it when the connection
  is back: a request from an hour ago, whose caller has long been told that it
  failed.
- Waiting in `Send` until the connection is back, whatever the context says. The
  program stands still meanwhile, and what leaves in the end is old.
- Waiting for a connection in `Open`. Two programs that wait for each other never
  start.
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

| | A topic | `Retained` | A service |
|---|---|---|---|
| ROS 2 | a topic, with a QoS that whoever makes the driver chooses per name | `TRANSIENT_LOCAL`, depth 1 | a service |
| MQTT 5 | a topic | a retained message, sent again on every connection. One of no bytes means that the topic is to be forgotten | a request with a response topic and correlation data, at QoS 0, from a shared subscription |
| NATS | a subject | the last message of each subject in a JetStream stream. Without JetStream, refuse it | request and reply, in a queue group |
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
