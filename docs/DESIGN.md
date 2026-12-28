# Design

What the package is for, how it is put together, and why it is not put together
in some other way. For using it see the [README](../README.md), for what can be
added to it and what that touches [EXTENSIBILITY.md](EXTENSIBILITY.md), and for
adding a transport [DRIVERS.md](DRIVERS.md).

## One boundary

```mermaid
flowchart LR
    main["main"]
    subgraph programs["knows no transport"]
        program["your program"]
        contract["your contract<br/>Topic, Service"]
        threepio["threepio<br/>State, Stream, Publisher,<br/>Client, Handle"]
    end
    driver["package driver<br/>what a transport has to do"]
    subgraph transports["knows no program, and no message"]
        adapter["a driver"]
        client["the client library<br/>of its transport"]
    end
    main --> program
    main --> adapter
    program --> contract
    program --> threepio
    contract --> threepio
    threepio --> driver
    adapter --> driver
    adapter --> client
```

An arrow says that one imports the other. There is none from a program to a
transport, or back: a transport ends at `driver.Driver`, and only `main` knows
which one it is. A program may name that interface, as the type of what it is
given.

The two sides have opposite wishes. A program wants few, sharp promises, and a
transport has its own idea of all of them. So the driver interface is small and
says exactly what is asked, and what programs like to have, such as a newest
value, an age, a queue per reader or an orderly shutdown, is written once in the
middle.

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

## What happens

A node only moves forward. Everything is declared before it opens and used while it
is open, so a driver has no other order to be ready for:

```mermaid
stateDiagram-v2
    direction LR
    [*] --> declaring : New
    declaring --> opening : Open
    opening --> open : all it needs can be used
    opening --> closed : something cannot, or Close
    declaring --> closed : Close
    open --> closed : Close
    closed --> [*]
```

**Opening** finds what cannot work, all of it at once:

```mermaid
flowchart LR
    declared["an endpoint<br/>is declared"] --> right{"does the<br/>declaration<br/>make sense?"}
    right -- "yes" --> able{"can this<br/>transport<br/>do it?"}
    able -- "yes" --> usable["it can be used<br/>once Open returns"]
    able -- "no" --> optional{"is it<br/>Optional?"}
    optional -- "yes" --> without["Open succeeds without it,<br/>and tells Hooks.Unavailable"]
    optional -- "no" --> fails["Open fails,<br/>and names them all"]
    right -- "no" --> fails
```

**A message** is decoded once, however many read it, and the driver waits for none
of them:

```mermaid
sequenceDiagram
    participant D as the driver
    participant F as feed
    participant S as State
    participant Q as Subscription<br/>one per reader
    participant P as the program
    D->>F: Deliver(m)
    F->>F: decode m
    F->>S: this is the newest
    F->>Q: queue it, in place of the oldest if there is no room
    F-->>D: go on
    P->>S: Get()
    S-->>P: the newest, unless it is too old
    Q-->>P: the next, whenever the reader is ready
```

**A request** ends in an answer, or in an error that says what is known about it:

```mermaid
sequenceDiagram
    participant P as the program
    participant A as its driver
    participant B as the driver of<br/>the other side
    participant H as its handler
    P->>A: Call(ctx, req)
    alt it is certain that nobody gets it
        A-->>P: ErrNotSent, so asking again repeats nothing
    else it leaves
        A->>B: the request
        B->>H: Handle(ctx, req, answer)
        alt it is answered
            H->>B: answer(ctx, res, nil)
            B->>A: the response
            A-->>P: the response
        else the handler returns an error
            H->>B: answer(ctx, nil, err)
            B->>A: that it was refused, if the transport can say so
            A-->>P: ErrRefused
        else nothing comes in time
            A-->>P: ErrNoAnswer, so it may have been done
        end
    end
```

**Closing** waits for what is under way, and only then closes the transport below:

```mermaid
sequenceDiagram
    participant P as the program
    participant N as Node
    participant W as sends, calls<br/>and handlers
    participant D as the driver
    P->>N: Close()
    Note over N: nothing new begins
    N->>W: your ctx has ended
    N->>D: stop every subscription
    W-->>N: all have returned, and every answer is out
    N->>D: Close()
    Note over D: what it has taken goes out,<br/>and it disconnects
    N-->>P: what went wrong on the way, if anything did
```

## Decisions

**Declare, then open.** Every endpoint is known before anything runs. Some
transports need that, because they fix their endpoints as they start, and the
others lose nothing. It also puts everything that cannot work into one error at
startup. `Optional` takes out what the transport does not have, and never what the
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
does not implement them, so a new method breaks no driver.

**Refused, not weakened.** A transport that cannot keep a last message says so,
instead of accepting the topic and dropping that part. The difference would show
up long after, in a program that starts in a different order.

**An error says what is known about the request.** Whether something was
certainly not sent decides whether it may be sent again, and only the driver
knows. `database/sql` has the same rule for `driver.ErrBadConn`. The package never
sends anything again itself, because whether doing it twice is harmless is known
to nobody but the program.

**A state has an age.** What is there and what is true now are the same thing
only while messages keep coming. `NewState` asks for the age because there is no
good default, and a topic published on change says `NeverStale` where everybody
can see it.

**A last message outlives a connection, and nothing else does.** What is
published on change is often sent once, as a program starts, when there may be no
connection yet. Having the program send it again would mean telling it about
connections, so the driver keeps it, and gives it to a broker that has forgotten
it.

**Anything else leaves when it is sent, or not at all.** Whoever makes a request
decides on what is true then, and the other side acts on it when it arrives. So
one that nobody takes fails at once, and because it is gone for good, making it
again is safe. Client libraries that reconnect by themselves like to keep it until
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
- **Draining, as a call of its own.** It is what `Close` does.

## Others

| | The same idea | Not taken |
|---|---|---|
| `database/sql` | a package for programs and one for drivers, optional interfaces, an error for "certainly not done" | the registry, and trying again on another connection |
| Go CDK `pubsub` | portable type, driver interface, and a conformance test every driver runs | batches, acknowledgements and the retries that go with them, and error codes |
| Watermill | the in-process implementation for tests, and testing drivers through a broken connection | the router, messages as bytes, and catching panics |
| `x/net/nettest` | a conformance test that is given a function which makes a connected pair | |
| nats.go, autopaho | connecting for as long as it takes, and subscriptions that outlive a connection | what they keep of what is sent without one |
| NATS micro | endpoints under a prefix, which is `Under` | |

## Locks

For whoever changes `node.go` or `feed.go`.

| Lock | Guards | Held while |
|---|---|---|
| `Node.opening` | that `Close` does not overtake `Open` | `Open` runs |
| `feed.gate` | whether the topic is being received | the driver starts or stops receiving |
| `Node.mu` | the phase, and what was declared | an endpoint is declared, or a use is counted |
| `feed.mu` | the messages, who reads them, and which wait for `Every` | a message is handed out |

They are taken in that order. The driver may be inside `Deliver` when it is asked
to stop, and waits for it. So `Deliver` takes `feed.mu` only, and nobody holds
that while asking the driver for anything.

`Node.busy` counts sends, calls, waits, and handlers until they have answered. It
only grows under `Node.mu` while the node is open, so once the phase is closed it
can only shrink, and `Close` can wait for it.
