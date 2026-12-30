# Extensibility

A design is open to a change if making it touches one place. This is what the
package was made to have added to it, what each of those touches, and what was
done to keep it at that. [ARCHITECTURE.md](ARCHITECTURE.md) has the parts and how they
work together, [DESIGN.md](DESIGN.md) says why they are shaped like this, and
[DRIVERS.md](DRIVERS.md) walks through the addition it was made for first of all, one
more transport.

## What can be added

Whatever has a + here comes from outside, and what is already there stays as it
is:

```mermaid
flowchart TB
    subgraph program["your program"]
        direction LR
        contract["the contract<br/>+ a topic, a procedure"] --> reader["what it declares<br/>+ a reader of your own"]
    end
    program --> node["nodes<br/>+ one for each peer"]
    node --> layer["layers<br/>+ log, count, trace, forbid"]
    layer --> mux["Mux<br/>+ a route"]
    mux --> drivers["drivers<br/>+ another transport"]
    codec["codecs<br/>+ another encoding"] -.-> drivers
```

| To | write | and change |
|---|---|---|
| use another transport | a driver | the line in `main` that makes one |
| use two at once | which endpoints go where, for `Mux` | that line |
| encode messages in another way | a `driver.Codec`, for a driver that takes one | that line |
| log, count, trace or forbid, on any transport | a layer | that line |
| say one more thing to each other | a `Topic` or a `Procedure` in the contract | the programs that say it |
| deal with one more of a kind | nothing | how many nodes the program opens |
| read a topic in a way of your own | a type on top of `State` or `Stream` | the programs that read it like that |
| use what only one transport has | an interface that says what you need of it | the one program that needs it |

The first row looks like [`examples/udp`](../examples/udp): one file, and no other
package here knows that it exists.

One kind of addition is made inside: to ask transports for something none has been
asked for before. It leaves the drivers and programs that are there alone too, and
has [a section of its own](#asking-transports-for-something-new).

## How it was kept at that

**Both sides depend on `driver`, and `driver` on neither.** A program is written
against the package, a driver against `driver`, and only `main` imports the two of
them. So either can be replaced, tested or added to without the other. The arrows
are in [ARCHITECTURE.md](ARCHITECTURE.md#one-boundary).

**A driver implements what its transport can do, and no more.** Next to `Driver`
there are four small interfaces rather than one large one. UDP has two of them,
and is a complete driver. With one large interface, every driver would have to say
something about whatever is added to it.

**What stands in front of a driver is a driver.** A layer has one behind it and
`Mux` has several, and a node cannot tell them from one that has a transport. So
each is written once for all transports, and they go together in any order:

```mermaid
flowchart LR
    node["Node"] --> counts["a layer<br/>that counts"] --> mux["Mux"]
    mux -- "everything else" --> forbids["a layer that<br/>forbids sending"] --> older["the older driver"]
    mux -- "the valve" --> newer["the newer driver"]
```

This is all of the one that counts:

```go
// counted is a layer that counts what is sent, over whatever is behind it.
type counted struct {
	driver.Driver
	sent *atomic.Int64
}

func (l counted) Next() driver.Driver { return l.Driver }

func (l counted) DeclarePublisher(ep driver.Endpoint) (driver.Send, error) {
	send, err := driver.DeclarePublisher(l.Driver, ep)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, v any) error {
		l.sent.Add(1)
		return send(ctx, v)
	}, nil
}
```

It says nothing about receiving or calls. Those are found behind it, by
`driver.Find`, and so will be what is added after it was written.

**What differs is an argument.** The contract, the driver, its codec and the hooks
are all handed in. No driver is registered anywhere, nothing is global, and no
setting names an implementation. So there can be two of anything: two transports
in a program, two programs in a test, a node for each of a hundred peers.

**Message types end at the node.** A program that sends the wrong type does not
compile. A driver is given `any` to send and leaves it to a codec, and what arrives it
hands over without having looked at it. So a type that is yet to be written is nothing it
has to hear of.

**What a driver has to do is a test.** Whoever adds a transport need not know what
the others have in common. [`drivertest`](../drivertest) does, and runs here on
the network in memory, on two of them behind a `Mux`, on UDP, and on drivers that
were broken on purpose to see whether it notices.

**What is not there is refused.** `Open` fails for what a transport does not do.
So something new can come to one transport first and to others later or never, and
nobody learns that from a message that does not arrive.

## Moving to another transport

It need not happen at once:

```mermaid
flowchart TB
    subgraph before
        direction LR
        n1["Node"] --> o1["the older driver"]
    end
    subgraph between["on the way"]
        direction LR
        n2["Node"] --> m2["Mux"]
        m2 -- "what has moved" --> w2["the newer driver"]
        m2 -- "the rest" --> o2["the older driver"]
    end
    subgraph after
        direction LR
        n3["Node"] --> w3["the newer driver"]
    end
    before ~~~ between ~~~ after
```

The program, its contract and its tests are the same in all three. What moves is
a function in `main` that says which endpoints have:

```go
moved := func(ep threepio.Endpoint) bool { return driver.Match(greenhouse.SetValve.Name, ep.Name) }
n := threepio.New(threepio.Mux(older.Driver(), threepio.Route{Match: moved, Driver: newer.Driver()}))
```

An endpoint is on one of the two and never on both, so nothing is done twice. A topic can
have the same name as a procedure, and `ep.Procedure` tells them apart. With nothing but
that in the function, all calls move and all topics stay. What was made with `Under` has another
name, and takes a pattern in the function: `greenhouse.SetValve.Under("house/{id}").Name`. A route
that matches nothing is no error, and what it was meant for stays where it was.

## Asking transports for something new

Suppose programs want to know whether anybody serves a procedure. It takes:

1. in `driver`, an interface with one method that declares it, next to `Caller`
   and the others, and a function that finds it, next to `DeclareCaller`,
2. in `threepio`, a type that declares it on a node, and one more method on `Mux`,
   which hands it to the driver the endpoint belongs to,
3. in `drivertest`, a check, which is skipped for a driver without it,
4. and the drivers that can tell.

No other driver changes, and no program. One that asks for it over a driver from
before finds out as it opens, and one that can do without says `Optional()`:

```
threepio: probe "greenhouse/valve/set": the transport does not probe: unsupported operation
```

## What may grow, and how

For whoever changes the package and does not want to break those who use it:

| | may get | since |
|---|---|---|
| `Endpoint`, `Reading`, `Hooks`, `Route`, `drivertest.Suite` | a field that means what held before when it is left out, as `Endpoint` got `Procedure` | nobody has to mention it who writes the names of the fields |
| `NewState` and the others that declare | an `Option` | the calls that are there stay as they are |
| `Sink`, `Handler` | a method, as they got `Recover` | drivers call them, and a layer that changes one embeds it |
| `Driver`, `Publisher`, `Subscriber`, `Caller`, `Server`, `Message`, `Codec` | nothing, but another interface next to them | others implement them, and none would compile |
| what a driver delivers | another kind of `Message` that says what it is as it is decoded, as [`Deleted`](../driver/deleted.go) does | a layer hands on what it does not know |
| an error | one that says more and comes with it, as `ErrUnserved` does with `ErrNotSent` | `errors.Is` finds the one from before |
| what a driver is asked to do as it sends | something in the `ctx` that a function of `driver` looks for, as [`Leaving`](../driver/leaving.go) does | one that does not call it goes on as before |

A field that a driver has to honour is not enough by itself. A driver from before
would take the endpoint and leave that part out, which is what nobody notices.
That takes an interface, as above, so that the package can see who knows of it.

`Caller` is the one that has changed all the same, in v0.3.0. Until then a driver decoded
the answer to a request, and an error of the program's own decoder came out of it like one
of the transport. It could say that the request was never sent. With another interface
next to `Caller`, the drivers from before would have kept that mistake without anybody
noticing. As it is, none of them compiles until somebody has looked at it. That was for
v0, and once there is a v1 it takes a v2.

## Where it ends

- **What only one transport has stays there.** Settings such as a QoS are arguments
  of its driver. A program can ask for more with `driver.Find`, and is then tied to
  that transport in the one place that says so. `Find` looks through layers, and
  not into a `Mux`, which cannot tell which of its drivers is meant.
- **A pattern reads one transport.** Behind a `Mux` it belongs to one driver like any
  other endpoint. A topic that has moved to another is not found by a pattern that has
  not, so let what one pattern reads move together, or read each part with a pattern of
  its own.
- **A layer forbids what it knows of.** What is added to the package later goes past it.
  One that is there for safety is [written the other way round](DRIVERS.md#a-layer-in-front-of-a-driver),
  and lets through what it knows of.
- **Acknowledged messages, work queues and streaming calls** are
  [left out](../README.md#what-it-leaves-out) on purpose. If one ever comes, it
  comes as an operation of its own, and changes nothing about those there are.
