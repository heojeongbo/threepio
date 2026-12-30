<p align="center">
  <img src="docs/threepio.svg" width="420" alt="A small plug with a face stands on its three pins, between a speech bubble with a wave in it and one with a row of blocks.">
</p>

# threepio

Typed messages between programs, whatever carries them.

```sh
go get github.com/heojeongbo/threepio
```

A program that talks to others tends to grow around its transport. The client
library's handles, names and delivery settings end up in every file, a test
needs the real thing running, and moving to another transport means touching
all of it.

`threepio` puts the transport behind one small interface. A program declares
what it reads, sends, calls and serves, and is handed the rest:

| | knows | does not know |
|---|---|---|
| the contract | names, message types, which topics keep their last message | any transport |
| the program | the contract, and what it needs of each part of it | any transport |
| a driver | one transport | any program, or any message |
| `main` | which driver it is today | |

```mermaid
flowchart LR
    subgraph program["your program"]
        contract["the contract<br/>Topic, Procedure"] --> uses["State, Stream, Publisher,<br/>Client, Handle"]
    end
    uses --> node["Node"] --> boundary{{"driver.Driver"}}
    boundary --> memory["memory<br/>for tests"]
    boundary --> yours["a driver of yours"] --> transport(["a transport"])
    boundary --> mux["Mux<br/>several drivers as one"]
```

Nothing is global and nothing registers itself. The library depends on nothing
but the standard library, and `scripts/test.sh` sees to that.

## Usage

**The contract is a value.** It binds a name to a message type once, for every
program that shares it:

```go
var (
	Temperature = threepio.Topic[Reading]{Name: "greenhouse/temperature"}
	DoorState   = threepio.Topic[Door]{Name: "greenhouse/door", Retained: true}
	SetValve    = threepio.Procedure[ValveRequest, ValveResponse]{Name: "greenhouse/valve/set"}
)
```

Sharing the variable is also what makes two programs agree on the type. Where they
cannot, only the transport sees both of them: name the message in `Type`, for a
transport that compares it, or use a codec that refuses what does not fit.

**The program is given its transport.** It declares what it needs, and `Open`
fails if there is any of it that the transport cannot do:

```go
// New returns a thermostat on the transport of d.
func New(d driver.Driver) *Thermostat {
	n := threepio.New(d)
	return &Thermostat{
		Node:        n,
		temperature: threepio.NewState(n, greenhouse.Temperature, 2*time.Second),
		valve:       threepio.NewClient(n, greenhouse.SetValve, 3*time.Second),
	}
}

// Step looks once, and opens the valve if it is too warm.
func (t *Thermostat) Step(ctx context.Context) error {
	now, ok := t.temperature.Get()
	if !ok {
		return ErrNoReading // a sensor that went quiet does not still read 20 °C
	}
	if now.Celsius <= 30 {
		return nil
	}
	_, err := t.valve.Call(ctx, &greenhouse.ValveRequest{Percent: 100})
	return err
}
```

**Its test hands it another one.** The other side is one more node, on a network
in memory where a message has arrived when `Send` returns, so there is nothing
to wait for and nothing to start:

```go
net := memory.NewNetwork(driver.JSON)
// ...
th := thermostat.New(net.Driver())
defer th.Close()
x.NoError(th.Open(t.Context()))
// ...
x.NoError(temperature.Send(t.Context(), &greenhouse.Reading{Celsius: 31}))
x.NoError(th.Step(t.Context()))
x.Equal(100, valve)
```

The whole of it is in [`examples`](examples).

## What to declare

| A program that | declares | and uses |
|---|---|---|
| needs to know what is true now | `NewState(n, topic, staleAfter)` | `Get`: the newest message, unless it is too old |
| reads back what it changed | the same | `Wait`: the newest message that arrived after a given time |
| handles every message | `NewStream(n, topic)` | `Subscribe(room)`: a queue of its own with room for so many, to read from its `C` |
| sends | `NewPublisher(n, topic)` | `Send` |
| asks others for something | `NewClient(n, procedure, timeout)` | `Call`, or `CallThrough` for what cannot be taken back |
| does something for others | `Handle(n, procedure, fn)` | |

`Optional()` lets the program run where the transport does not have an endpoint,
and `Every(d)` says how often a new message is enough.

## What an error says

Whether a request can be sent again is the first thing to know about one that
failed, so it is the first thing its error says:

| `errors.Is(err, …)` | What happened | Asking again |
|---|---|---|
| `ErrNotSent` | nobody got it, and nobody will | repeats nothing |
| and `ErrUnserved` | because nobody serves the procedure, if the transport can tell | repeats nothing |
| `ErrNoAnswer` | it left, and nobody knows what became of it | may do it twice |
| `ErrRefused` | the other side answered with an error, and may have done part of it | depends on what that error says |
| none of them | the transport failed on the way, or the answer cannot be decoded | may do it twice |

`ErrUnserved` is a reason, and otherwise an error is never two of these. One that is about
something else can be part of it: that of another request, for which a program gave up on
this one, or what a decoder of its own came to. That is in the text, and does not count as
what became of this request.

Whoever gives up on a `Call` hears one of these at once, whether the request has left or not.
But some requests cannot be taken back once they have left, such as one that switches a machine
off. `CallThrough` is for those. It can be given up until then, and after that it waits for what
becomes of the request, for no longer than the client's timeout.

No request is ever sent again behind the program's back. None is kept either,
for when there is somebody to take it: a valve that opens an hour after somebody
gave up on it is worse than one that does not. But one that has left can still be late, if the
network stands still, or the program that is to handle it. By then whoever asked has
`ErrNoAnswer`. If that must not happen, have the request say until when it holds.

If several programs serve a procedure, one that closes refuses what still comes to it, although
another could have taken it. That is an `ErrRefused` as well, of which nothing has been done.

## What goes wrong by itself

An error goes to whoever called, so a program that only sends or calls hears of a lost
connection when it does. Only what it sends on a retained topic is no error then: that is taken for
when there is a connection, and if none ever comes, `Close` says so. What goes wrong without
anybody having called, such as a message that cannot be decoded, a handler that fails or a
connection that nothing arrives on any more, is told to the node's `Hooks`, for each endpoint that
the program reads or serves:

```go
n.Hooks = threepio.Hooks{
	Failing:   func(_ threepio.Endpoint, err error) { fmt.Println(err) },
	Recovered: func(ep threepio.Endpoint) { fmt.Println(ep.Name, "works again") },
}
```

It is said once that an endpoint has begun to fail, however often it does until it works
again, and once that it does. If a pattern finds a topic whose messages cannot be decoded,
that is said by the name of the topic, so one broken sender among many is named and does not
drown out the rest. A topic and a procedure can have the same name, and `ep.Procedure` says
which of them it is. `Unavailable` names what is `Optional` and not there, and what is
declared too late. Once `Close` has returned, none of them is called any more, unless the
program declares something after it has begun to close. That is enough for a log or a gauge.
To see every message, put
[a layer](docs/DRIVERS.md#a-layer-in-front-of-a-driver) in front of the driver.

## Whose a message is

A `State` or a `Stream` decodes each message once and copies it for nobody, so it matters
who may change what:

| | |
|---|---|
| what `Send` and `Call` are given | is the caller's again when they return |
| what `Call` returns, and the request a handler is given | is theirs: nobody else has it |
| the response a handler returns | is read once more, to send it, so it must not go on changing |
| what `Get`, `Last`, `Wait` and a `Subscription` give | is shared by everybody who reads the topic |

A shared one is copied by whoever wants to change it:

```go
corrected := *now // a slice, a map or a pointer in it would need a copy of its own
corrected.Celsius -= 0.5
```

It is decoded where it arrives, and on many transports nothing else arrives until that is
done. So a decoder of your own, such as an `UnmarshalJSON`, does only that. What else it
takes to make sense of a message is asked for where it is read:

```go
m := <-sub.C
by, err := offset.Call(ctx, &m.Name)
```

## Transports

| Driver | |
|---|---|
| [`memory`](memory) | stays within the process: for tests, and for running without the other side |
| [`examples/udp`](examples/udp) | topics in UDP datagrams, to learn from |
| [`examples/brokers`](examples/brokers) | MQTT 5 and NATS, checked on a broker that is killed and started again |
| `threepio.Mux` | several as one: each endpoint, and so each pattern, belongs to one of them, for a program that is part here and part there |

A driver for the transport you have is yours to write, next to whatever knows
that transport. It connects and disconnects, and implements what the transport
can do out of publish, subscribe, call and serve. A program that declares
anything else is told so when it opens. [`docs/DRIVERS.md`](docs/DRIVERS.md)
walks through one, and package [`drivertest`](drivertest) checks it: the order of
messages, what happens around closing, whether a slow handler holds anybody up,
what becomes of a lost connection, and a good many things more.

## Many at once

A program that deals with many others of one kind, such as one screen that
controls every greenhouse, opens a node for each. One that hangs or fails holds
up nobody else's, and one that goes away takes only its own node with it.

Where they share a transport, each has the same endpoints under a name of its
own, and a pattern reads them all:

```go
north := threepio.NewPublisher(n, greenhouse.Temperature.Under("house/north"))
all := threepio.NewStream(n, greenhouse.Temperature.Under("house/{name}"))
```

## What holds on every transport

- **Found at startup.** What the transport cannot do is in the error of `Open`, all of it
  at once, and not in the silence of a message that never arrives. Only a `Stream` is
  received no sooner than somebody reads it, so `Subscribe` can fail as well. What the
  other side has to say comes later, to [`Hooks`](#what-goes-wrong-by-itself): that a
  broker refuses something, or is not there yet, which keeps no program from starting.
- **No reader holds up another.** One that falls behind loses the oldest
  messages of its own queue, and can ask how many.
- **Current, or not there.** `Get` never returns a message older than the program
  said it may be, counted from when it arrived, by the program's own clock. How old
  it was by then only its sender can say: have it put the time in the message, and
  ask `Last`. That matters most where a message takes longer to decode than the next
  one takes to come, since they then wait for their turn, more and more of them. A
  connection that is lost takes nothing back. What is there stays until
  it is too old, and with `NeverStale` for good, so listen to
  [`Hooks`](#what-goes-wrong-by-itself) where that matters. `Recovered` says that
  messages arrive again, and not that one has.
- **No more than asked for.** With `Every`, a reader gets the newest message that
  often, however many the transport delivers. That holds over time: two of them can come in half
  of that.
- **A last message is not lost.** Whoever subscribes to a retained topic late
  hears it, even if it was sent before there was a connection, or if the broker
  has been started again since, for as long as whoever sent it is there. It arrives once
  more after a lost connection, so it is not always news.
- **A deleted one is gone, as far as the transport says so.** If somebody has the last message
  deleted, a `State` has none any more, and whoever subscribes later does not hear it. A broker
  hardly says so of one that was deleted while the program was not connected, or that has expired.
  Whoever has read that one goes on with it, even once there is a connection again. And whoever has
  sent it may not hear of that either, and send it once more when it connects again.
- **Decoded once.** However many subscribe to a `State` or a `Stream`, they
  [share](#whose-a-message-is) each message. Whoever needs both the newest message and
  every one has them from one `State`, with its `Subscribe`.
- **Nothing after Close, and nothing lost by it without a word.** When `Close`
  returns, every send, call and handler has too, and nothing of the node is running.
  What they sent and answered is out, or the error says that it may not have arrived. It
  waits for a handler for as long as that takes, unless the program
  [leaves without it](docs/ARCHITECTURE.md#closing).

## What it leaves out

Acknowledged messages, work queues and streaming calls. They are not the same
thing on any two transports, and a program that needs them depends on more than
how its messages are carried.

## Cost

What the package adds to a message, over a transport that costs nothing
(`go test -run='^$' -bench=. -benchmem`, Apple M4 Pro, Go 1.26.4):

| | Time | Allocations |
|---|---:|---:|
| `State.Get` | 14 ns | 0 |
| `Publisher.Send` | 220 ns | 6 |
| `Client.Call` | 560 ns | 14 |
| Take a message off the transport, for a `State` | 53 ns | 2 |
| and hand it to 1 more reader | 110 ns | 2 |
| and to 10 | 340 ns | 2 |
| and to 100 | 2.5 µs | 2 |

## Development

```sh
# Check formatting and vet, race-test with coverage and then five more times,
# and fail below 100% coverage.
$ ./scripts/test.sh

# Race-test more, when chasing something intermittent.
$ THREEPIO_TEST_COUNT=50 ./scripts/test.sh

# The same, in the container CI uses.
$ docker buildx bake test
```

CI runs that container on `linux/amd64` and `linux/arm64`. The documents are part
of the test: every block of Go is a passage of a file that is compiled and run, and
what a diagram calls, or a link leads to, has to be there.

## Reading further

| | |
|---|---|
| [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) | how it works inside: the parts, what happens when, locks, memory, and who sees to each promise |
| [`docs/DESIGN.md`](docs/DESIGN.md) | why it is like that: the ideas, the patterns, and what was decided against |
| [`docs/EXTENSIBILITY.md`](docs/EXTENSIBILITY.md) | what can be added, what that touches, and how it was kept at that |
| [`docs/DRIVERS.md`](docs/DRIVERS.md) | writing a driver, and layers in front of one |
| [`CHANGELOG.md`](CHANGELOG.md) | what changed |

## License

MIT
