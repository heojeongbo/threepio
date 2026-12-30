# Design

What the package is for, the ideas it is built on, and why it is not built in some
other way. How it works inside is in [ARCHITECTURE.md](ARCHITECTURE.md), what can be
added to it and what that touches in [EXTENSIBILITY.md](EXTENSIBILITY.md), and how to
add a transport in [DRIVERS.md](DRIVERS.md). For using it see the
[README](../README.md).

## Two sides

A program and a transport have opposite wishes. A program wants few, sharp promises,
and a transport has its own idea of all of them. So the interface between them is
small and says exactly what is asked, and what programs like to have, such as a newest
value, an age, a queue per reader or an orderly shutdown, is written once in the
middle.

Neither side knows the other. A program is written against package `threepio`, a
driver against package `driver`, and only `main` has
[an arrow to both](ARCHITECTURE.md#one-boundary).

Everything comes in from outside: the contract as values, the driver, its codec
and the hooks as arguments. There is no global state, so two nodes in one process
have nothing to do with each other, and a test has nothing to reset.

## Patterns

What a program sees is at the top, the transports are at the bottom, and `Driver`
is all that they share:

```mermaid
classDiagram
    class State {
        +Get()
    }
    class Stream {
        +Subscribe(buffer)
    }
    class Publisher {
        +Send(ctx, v)
    }
    class Client {
        +Call(ctx, req)
        +CallThrough(ctx, req)
    }
    class Node {
        +Open(ctx)
        +Close()
    }
    class Driver {
        <<interface>>
        +Open(ctx)
        +Close()
    }
    feed --> Node
    Publisher --> Node
    Client --> Node
    Stream --> feed
    State --> feed
    feed --> Subscription : Observer
    Node --> Driver : Bridge
    Driver <|.. Layer : Decorator, of one driver
    Driver <|.. Mux : Composite, of several
    Driver <|.. memory : Adapter
    Driver <|.. udp : Adapter
    memory --> Codec : Strategy
```

| Pattern | Where | What it buys | What it costs |
|---|---|---|---|
| Bridge | what is declared on a `Node`, over `driver.Driver` | either side grows without the other: a new way to read a topic changes no driver, a new transport no program | what only one transport can do is not in reach of a program, unless it asks the driver itself with `driver.Find` |
| Adapter | a driver | the client library of a transport is known in one place | what the two disagree about has to be settled there, or refused |
| Dependency injection | contract, driver, codec and hooks are arguments | tests, fakes and several transports need no special support | `main` has to put it together |
| Strategy | `driver.Codec`, `Route.Match` | the encoding and the split between transports are chosen from outside | |
| Decorator | `driver.Layer` | one thing about a driver can be changed without knowing the driver, which is how the tests here break one | a layer that hides an operation has to do so on purpose, since `Find` looks past it |
| Composite | `Mux` | several transports are one driver, and `Node` never learns of it | |
| Observer | `Subscription` | readers come and go without knowing each other | a queue for each, and a rule for when it is full |

## Decisions

**Topic and procedure.** The two words are not those of one transport.
[WAMP](https://wamp-proto.org/wamp_latest_ietf.html), which has both side by side
too, calls them that, and [Connect](https://pkg.go.dev/connectrpc.com/connect#Spec)
says procedure for what is called. *Service* would be the obvious word for some and
the wrong one for others: it is a group of procedures in gRPC, and a program that
runs nearly everywhere else.

**Declare, then open.** Every endpoint is known before anything runs. Some
transports need that, because they fix their endpoints as they start, and the
others lose nothing. It also puts everything that the transport cannot do into one error
at startup. `Optional` takes out what the transport does not have, and never what the
program got wrong, which a log would show as one more thing that is not there. The
price is that a program cannot begin to use a new topic halfway. It opens another
node for that, which is cheap, or reads a pattern.

**A driver says what it can do by what it implements.** The alternative is one
interface with every operation and a way to ask which of them are real. That
compiles when it should not, and every driver spells out what it has not got.
Four small interfaces are checked by the compiler, and a missing one is found
where the endpoint is declared.

**What there is more to ask of a driver becomes one more small interface.** A
driver has it or has not, and those that were there before go on as they are.
What a driver is given can simply grow: it calls `Sink` and `Handler`, and
does not implement them, so a new method breaks no driver. `Recover` came that way.

**Refused, not weakened.** A transport that cannot keep a last message says so,
instead of accepting the topic and dropping that part. The difference would show
up long after, in a program that starts in a different order.

**An error says what is known about the request.** Whether something was
certainly not sent decides whether it may be sent again, and only the driver
knows. `database/sql` has the same rule for `driver.ErrBadConn`. The package never
sends anything again itself, because whether doing it twice is harmless is known
to nobody but the program.

**What cannot be taken back is waited for.** A program that gives up on a call wants to go on with
something else, so `Call` returns at once, whether the request has left or not. But if that is to
switch a machine off, whoever goes would never hear that the machine has refused, and could take
it for off. So `CallThrough` can be given up only until the request leaves. When that is only
the driver knows, and it says so with `driver.Leaving`. One from before that goes on as it was:
`CallThrough` is `Call` there. The other way, to have every call wait, would keep a program from
going on that has no use for the answer any more.

**What became of one request says nothing about another.** A program that asks for
several things often gives up on the rest when one fails, and passes on its error as
the reason. If that one was not sent, the reason says so, and the others may have been
done all the same. So `Call` has the reason in its error, for whoever wants to know why,
and keeps it from answering for the request itself.

**A driver carries, and the package decodes.** The decoder of a message is the program's
own code, and can fail for reasons of its own, among them that another request was not
sent. If a driver decoded the answers it returns, that would come out of it as what became
of the request, and each driver would have to know better. So it returns an answer as it
came, just as it hands over messages and requests.

**Decoding is not the place to ask.** A message is decoded where it arrives, since what it
is made of is the driver's, which uses it again for the next one. A decoder that asks for
something, such as a value to correct a reading by, then waits for an answer on the very
goroutine that would receive it. To allow that, every message would have to be copied and
queued for another goroutine, on every transport, for the few that need more than their
own bytes. Whoever reads a subscription has a goroutine of its own already, and
[asks there](../README.md#whose-a-message-is).

**A state has an age.** What is there and what is true now are the same thing
only while messages keep coming. `NewState` asks for the age because there is no
good default, and a topic published on change says `NeverStale` where everybody
can see it.

**Failing is something an endpoint is, not something it does.** A topic nobody can
decode fails as often as it is sent, and a lost connection takes everything that is read or
served with it. So a program is told when that begins and when it is over, once each and in
that order, and can keep a log or a light by it. What is wrong with the transport and what
is wrong with the messages are kept apart, since neither says anything of the other: a
request that was there before and is handled well does not mean that another one would
arrive. So are the topics that a pattern finds, since one of many that sends nonsense is not
mended by the next message from another.

**A last message outlives a connection, and no other does.** What is
published on change is often sent once, as a program starts, when there may be no
connection yet. Having the program send it again would mean telling it about
connections, so the driver keeps it, and gives it to a broker that has forgotten
it.

**Anything else leaves when it is sent, or not at all.** Whoever makes a request
decides on what is true then, and the other side acts on it when it arrives. So
one that nobody takes fails at once wherever the transport can tell, and because it is gone
for good, making it again is safe. Client libraries that reconnect by themselves like to keep it until
they are back, which is right for a log and wrong for a valve.

**Answering is part of handling.** A driver is not returned an answer. It hands
over the request along with a function that answers it. So the package knows when
the last answer is out, and closes the driver no sooner, and a program hears of
an answer that was lost, which nobody else could tell it.

**Readers lose, transports do not wait.** Holding up the transport for the
slowest reader makes one program's problem everybody's. The oldest message goes,
because for most of what is published the newest matters most, and the count is
there for whoever needs to know.

**How often is for the program to say, and for the package to keep.** A driver
that polls can poll less often if it knows, and most others have nothing to gain.
Were it up to them, a program would hear of a topic at another rate on every
transport, and so would everybody it passes the messages on to.

**One node for each peer.** A program with many of one kind to deal with could
have one node that knows them all. Then something has to be done about one that
hangs, one that is not there yet and one that leaves, over and over. A node each
has those answers already.

**An endpoint belongs to one transport for good.** `Mux` could try the other one
when the first fails, and then a command would arrive twice on the day it matters
most.

**The newest value is read without a lock.** It is what control loops do, at their
rate, and it should not wait for a message that is being delivered.

**Strict in memory.** On most transports two programs that disagree about an
endpoint get silence. The in-memory network refuses it, because it is where such
a thing should come out.

## Decided against

- **A registry of drivers**, as `sql.Register` has. It turns a dependency into a
  string and an import with a side effect, and there is one line to save.
- **Middleware around messages.** What applies to every message belongs in front
  of the driver, where `Layer` is. What applies to one topic belongs in the
  program.
- **Raw bytes in the program's interface.** Whoever wants to pass messages through
  undecoded cares about the encoding, and then about the transport.
- **Reconnecting in the package.** Only the driver knows what is lost with a
  connection. The package says what has to hold, and `drivertest` checks it.
- **Retry, with or without backoff.** See above.
- **Error codes.** What a program does about a failed request depends on whether
  it left and whether it was refused, and there is an error for each. A list of
  codes has more to say, on which no two transports agree.
- **Catching a panic in a handler.** Whoever wants that wraps the handler. A
  program that panics unasked had better end.
- **Draining, as a call of its own.** `Close` waits for whatever is under way, and has it
  know by its context that it is to end.

## Others

| | The same idea | Not taken |
|---|---|---|
| `database/sql` | a package for programs and one for drivers, optional interfaces, an error for "certainly not done" | the registry, and trying again on another connection |
| Go CDK `pubsub` | portable type, driver interface, and a conformance test every driver runs | batches, acknowledgements and the retries that go with them, and error codes |
| Watermill | the in-process implementation for tests, and testing drivers through a broken connection | the router, messages as bytes, and catching panics |
| `x/net/nettest` | a conformance test that is given a function which makes a connected pair | |
| nats.go, autopaho | connecting for as long as it takes, and subscriptions that outlive a connection | what they keep of what is sent without one |
| NATS micro | endpoints under a prefix, which is `Under` | |
