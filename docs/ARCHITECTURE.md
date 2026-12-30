# Architecture

How the package is built: its parts, what happens when a program uses them, which
locks there are, what takes memory, and who sees to each thing it promises. It is for
whoever changes the package, or wants to know what they build on.

Why it is built like this is in [DESIGN.md](DESIGN.md), what can be added to it in
[EXTENSIBILITY.md](EXTENSIBILITY.md), and how to connect a transport in
[DRIVERS.md](DRIVERS.md).

In short: a program declares what it reads, sends, calls and serves on a `Node`. The
node passes that on to a driver, which knows the transport, and does everything in
between that programs would otherwise each do for themselves. It finds at startup what
cannot work, keeps the newest message for whoever asks, gives every reader a queue of
its own, says of a failed request what is known about it, and closes it all in order.

## One boundary

```mermaid
flowchart TB
    main["main"]
    program["your program<br/>and its contract<br/>know no transport"]
    threepio["threepio<br/>State, Stream, Publisher,<br/>Client, Handle"]
    adapter["a driver<br/>knows no program"]
    driver["package driver<br/>what a transport has to do"]
    client["the client library<br/>of its transport"]
    main --> program
    main --> adapter
    program --> threepio
    threepio --> driver
    adapter --> driver
    adapter --> client
```

An arrow says that one imports the other. There is none from a program to a
transport, or back: a transport ends at `driver.Driver`, and only `main` knows
which one it is. A program may name that interface, as the type of what it is
given. A driver is given messages without their type, and leaves them to a codec.

| Package | What it is | Imports |
|---|---|---|
| `threepio` | what a program uses | `driver` |
| [`driver`](../driver) | what a transport has to do: a few interfaces, four errors, names and codecs | |
| [`memory`](../memory) | a transport within the process, for tests | `driver` |
| [`drivertest`](../drivertest) | the checks that every driver has to pass | `driver` |
| [`examples/greenhouse`](../examples/greenhouse), [`examples/thermostat`](../examples/thermostat) | a contract, and a program with its test | `threepio`, and `driver` for the type of what the program is given |
| [`examples/udp`](../examples/udp) | a small driver, to learn from | `driver` |
| [`internal/faulty`](../internal/faulty) | a layer that breaks one thing about a driver, for the tests here | `driver` |
| [`internal/leaving`](../internal/leaving) | what `threepio` puts into the context of a request that can be taken back only until it leaves, and `driver` asks | |

Beyond that there is only the standard library, except in tests. `scripts/test.sh`
fails if that changes.

## Parts

Inside package `threepio`, everything a program declares is an `endpoint` of its
`Node`, and whoever reads a topic does so through a `feed`:

```mermaid
flowchart TB
    subgraph declared["what a program declares"]
        direction LR
        Stream
        State
        Publisher
        Client
        Handle
    end
    subgraph inside["what they have in common"]
        direction TB
        feed --> pacer
        feed --> Subscription
        feed --> endpoint
        endpoint --> Node
    end
    Stream --> feed
    State --> feed
    Publisher --> endpoint
    Client --> endpoint
    Handle --> endpoint
    Node --> boundary{{"driver.Driver"}}
    boundary --> Mux["Mux<br/>several drivers as one"]
    boundary --> adapter["a driver"]
```

| Part | File | What it takes care of |
|---|---|---|
| `Node` | [`node.go`](../node.go) | how far the program has come, and so what can be declared or used. The context that everything ends with. What `Open` fails with, and the order in which `Close` ends things |
| `endpoint` | [`endpoint.go`](../endpoint.go) | what everything declared has in common: whether it makes sense, why it cannot be used, whether something is wrong with it just now, and what the hooks have been told of that |
| `feed` | [`feed.go`](../feed.go) | one subscription on the transport and everybody in the program who reads it: decoding, the newest message, the last ones of a retained topic, and who waits for the next |
| `Subscription` | [`feed.go`](../feed.go) | the queue of one reader |
| `pacer` | [`pace.go`](../pace.go) | `Every`: which message is handed on now, and which has to wait |
| `State`, `Stream` | [`state.go`](../state.go), [`stream.go`](../stream.go) | two ways to look at a feed: what is true now, and every message |
| `Publisher` | [`publisher.go`](../publisher.go) | sending |
| `Client` | [`client.go`](../client.go) | the timeout, and what an error says about the request |
| `Handle` | [`server.go`](../server.go) | calling a handler, and seeing its answer out |
| `Mux` | [`mux.go`](../mux.go) | which of several drivers an endpoint belongs to |
| `Topic`, `Procedure`, `Message` | [`topic.go`](../topic.go) | what programs share |

## What happens

### From New to Close

A node only moves forward. Everything is declared before it opens and used while it
is open, so a driver has no other order to be ready for:

```mermaid
stateDiagram-v2
    [*] --> declaring : New
    declaring --> opening : Open
    opening --> open : all it needs can be used
    open --> closed : Close
    opening --> closed : something cannot, its context ends, or Close
    declaring --> closed : Close
    closed --> [*]
```

### Opening

Opening finds what the transport cannot do, all of it at once:

```mermaid
flowchart TB
    declared["an endpoint is declared"] --> right{"does the<br/>declaration<br/>make sense?"}
    right -- "yes" --> able{"can this<br/>transport<br/>do it?"}
    right -- "no" --> fails["Open fails,<br/>and names them all"]
    able -- "no" --> optional{"is it<br/>Optional?"}
    able -- "yes" --> usable["it can be used<br/>once Open returns"]
    optional -- "no" --> fails
    optional -- "yes" --> without["Open succeeds without it,<br/>and tells Hooks.Unavailable"]
```

Then the driver connects, and every `State` starts to receive. If one of those cannot,
that is an error of `Open` too. A `Stream` starts when somebody subscribes, so that
is where it can fail. What only the other side knows is none, since it can take any time to
come: that a broker refuses something, or that there is no connection yet. The hooks are told
of either.

Requests can arrive as soon as the driver is connected, and the handler may use the node. So
one that comes before all of this is done waits for it, which is a moment, unless another
driver of a [`Mux`](../mux.go) takes its time. After a second it is refused, for whoever asked
for something then does not want it now.

If the context of `Open` ends on the way, the node does not open, and what has begun is
ended again. The node asks before each of these steps and after the last one, so a driver
has to look at the context only while it waits for something. The hooks are told after
that. A node that has come so far is open, whatever becomes of the context then.

### A message

A `State` or a `Stream` decodes a message once, however many read it, and the driver waits for
none of them:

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

With `Every`, the `pacer` stands before the queues. A message that comes too soon after
the last of its topic waits there until it is time, and makes way for any that is newer.
`State.Get` and `Wait` see it at once all the same.

### A last message that is deleted

The last message of a retained topic goes on being true until there is another one, or until
somebody has it deleted, as whoever looks after a broker can. The package has no way to do
that, but it goes along with it:

```mermaid
sequenceDiagram
    participant T as the transport
    participant D as the driver
    participant F as feed
    participant P as the program
    T->>D: the last message of this topic is gone
    D->>F: Deliver(Deleted), after whatever came before it
    F->>F: forget the message, and what waits for Every
    P->>F: State.Get()
    F-->>P: nothing, until there is another message
    P->>F: Stream.Subscribe()
    F-->>P: the last message of each topic but this one
```

[`Deleted`](../driver/deleted.go) is a `driver.Message` like any other, so it keeps its place among
them, and a layer that has never heard of it hands it on. Its `Decode` says what it is, with
`driver.ErrDeleted`. A message that a program decodes with code of its own can say the same.

A subscription that was there before keeps what it has been handed, and is not told. What it
reads are messages, and there is none. A program that has to know asks a `State`. And nobody
hears of what a transport does not say. A broker hardly says that a message has expired, nor
what was deleted while a program was not connected. A `State` that has read that one goes on
with it, even once there is a connection again, and a program that starts then has none.

Whoever has sent the message is not told either. Its driver begins each connection with it, since a
broker that was started again knows nothing any more, and so brings it back.

### A request

A request ends in an answer, or in an error that says what is known about it:

```mermaid
sequenceDiagram
    participant P as Client,<br/>in the program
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
            A-->>P: the response, as it came
            P->>P: decode it
        else the handler returns an error
            H->>B: answer(ctx, nil, err)
            B->>A: that it was refused, if the transport can say so
            A-->>P: ErrRefused
        else nothing comes in time
            A-->>P: that ctx has ended
            Note over P: ErrNoAnswer, so it may have been done
        end
    end
```

A program that gives up on the answer ends the context, and hears at once what is known by then. That
is no help with a request that cannot be taken back once it has left: whoever has gone does not
hear that it was refused. So `CallThrough` hands the driver a context that ends with that of the
program only until the driver has asked [`Leaving`](../driver/leaving.go), which it does right
before the request leaves. After that it ends with the timeout of the client, or with the node.

Whatever arrives is decoded by the package: a message, a request and an answer. A driver
hands it over as it came. So what a program's own decoder makes of an answer never comes
out of the driver, where it would pass for what became of the request.

Errors from elsewhere can still be part of one of these. `ErrNoAnswer` comes with the
reason why the caller stopped waiting, which can be the error of another request for which
a program ends this one. They are in the text, and `errors.As` finds them, but
[`errors.Is`](../errors.go) finds one outcome at most: that the other one was not sent is
not true of this one.

### A lost connection

A lost connection is for the driver to deal with. A program notices that sending
fails and that what it knows gets old, and is told of both ends of it if it reads or serves
anything:

```mermaid
sequenceDiagram
    participant T as the transport
    participant D as the driver
    participant N as Node
    participant P as the program
    T--xD: the connection is lost
    D->>N: Fail(err), for each subscription and handler
    N->>P: Hooks.Failing, once for each
    P->>N: Send(ctx, v)
    N-->>P: ErrNotSent
    P->>N: Get()
    N-->>P: the newest message, until it is too old
    D->>T: connect, for as long as it takes
    D->>T: subscribe again, and send again what is retained
    D->>N: Recover(), once that is done
    N->>P: Hooks.Recovered, once for each
```

### Closing

Closing waits for what is under way, and only then closes the transport below:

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
    W-->>N: all have returned, and answered
    N->>D: Close()
    Note over D: what it has taken goes out,<br/>and it disconnects
    D-->>N: what may not have arrived, if anything
    N-->>P: that, and what went wrong on the way
```

What the driver has taken can still be on its way then, and nobody but `Close` waits for it. So
its error says if the connection is lost just as it does, if the broker does not say in time that
it has read all of it, and if no broker has ever got the last message of a retained topic. What was
on its way when a connection was lost before that is not in there. `Hooks.Failing` has said so by
then, if the program reads or serves anything.

If the node is still opening, that is given up and waited for before anything else, with
what it has to tell the hooks. The same goes for an endpoint that was declared too late,
which the hooks are being told of. So none of them is called once `Close` has returned,
and a program can put away what they write to. What it declares after `Close` has begun is
the exception: the hook is told of that where it is declared, and `Close` does not wait
for it.

A handler that takes no notice of its context holds this up for as long as it likes.
`Close` has no limit of its own, because there is nothing safe to do once it has
passed: the handler is still there, and so is what it uses. A program that is about to
end anyway can stop waiting:

```go
closed := make(chan error, 1)
go func() { closed <- n.Close() }()
select {
case err := <-closed:
	fmt.Println("closed:", err)
case <-time.After(10 * time.Millisecond):
	fmt.Println("a handler does not end")
}
```

Meanwhile no request is handled any more, but the transport does not know that before the driver
closes. So if several programs serve a procedure, it goes on giving some to this one, which
refuses them.

Only the answer has a limit. Once the node closes, one that the transport does not take is
given up a second after the handler has returned. The hooks are told of nothing any more by
then, so that is in the error of `Close` as well. So it is if the connection is lost while the
node still waits for a handler, since that may have taken with it what was sent just before.

## Who runs what

The package has no goroutine that runs all the time. A message or a request is dealt
with on the goroutine on which the driver brings it, and everything else on that of
whoever calls. Three things have a short one of their own: a timer hands on what had to
wait for `Every`, the timeout of a call passes, and when the node closes, the contexts of
what is under way end.

What several of them use at once is guarded by these:

| Lock | Guards | Held while |
|---|---|---|
| `feed.gate` | whether the topic is being received | the driver starts or stops receiving |
| `Node.mu` | how far the node is, and what was declared | an endpoint is declared, or a use is counted |
| `feed.mu` | the messages, who reads them, and which wait for `Every` | a message is handed out |
| `endpoint.telling` | whether the endpoint fails | a hook is told that it does, or no longer does |

They are taken in that order, and the last two never together. The driver may be
inside `Deliver` when it is asked to stop, and waits for it. So `Deliver` takes only
the last two, and nobody holds either while asking the driver for anything.

A driver that holds a lock of its own while it calls `Deliver`, `Fail` or `Recover`
comes in between: after `feed.gate`, before `feed.mu`. A hook is then called with that
lock held, and so is a decoder of the program's own, which is why neither may use a node
on the same transport. A driver has to see to it that one which sends or calls all the same
gets stuck for no longer than its context lets it. One that starts or stops a subscription
is stuck for good.

Two counters are there for `Close` to wait for: `Node.opening` has the `Open` in
progress, and what is declared too late until the hook has been told, and `Node.busy`
sends, calls, waits, and handlers until they have answered. Both only grow under `Node.mu`
and before the node is closed, so from then on they can only shrink.

What is declared is complete before `Node.mu` is taken to declare it, so an `Open` on
another goroutine finds nothing half made. And `State.Get` takes no lock at all: the
newest message is behind an atomic pointer.

## What takes memory

| What | keeps | until |
|---|---|---|
| a `State` | the newest message | the next one, or `Close` |
| a retained topic | the last message under each name, one unless it is a pattern | it is deleted, or `Close`, or for a `Stream` until nobody reads it |
| a `Subscription` | as many messages as it was given room for | its reader takes them |
| `Every` | for each topic with a message in the last period, when the next is due and one message at most | the period is over, or nobody reads it |
| an endpoint that fails | the error | it works again |
| a pattern, if a hook wants to hear of it | the name and the error of each topic whose last message could not be decoded | that works again, or `Close` |
| `memory.Network` | the last message of each retained topic, as a broker does, and what each name was first declared as | nobody has the network any more |

None of that grows with how many messages there have been. Three things grow with how many
names there are: a retained pattern, because whoever subscribes next is to hear the last
message of each, a pattern that keeps finding topics it cannot decode, and the network in
memory. That one holds everybody to what a name was first declared as, even once whoever
did so has closed. So tests that have nothing to do with each other have a network each. And
whatever a program still holds a pointer to stays, as everywhere.

## Who sees to what

The package can promise some things alone, and others only if the driver plays its part.
Each has a test here, or a check in `drivertest` that every driver runs:

| What holds | is up to | and checked by |
|---|---|---|
| no message is taken for a request, whatever the topic is called | the driver | [a topic and a procedure of the same name are kept apart](../drivertest/drivertest.go) |
| what the transport cannot do is in the error of `Open` | the driver, which refuses it, and `Node`, which collects | [`TestNode_Open`](../node_test.go), [a retained topic is refused](../drivertest/drivertest.go), [a pattern is refused](../drivertest/drivertest.go) |
| an `Open` that is given up begins nothing more, and leaves nothing open | `Node`, which looks at the context before every step and after the last, `Mux` before every driver, and a driver while it waits | [`TestNode_Open`](../node_test.go), [`TestMux`](../mux_test.go) |
| messages come in order, and one at a time | the driver | [messages arrive in the order they were sent](../drivertest/drivertest.go), [a sink is called by one goroutine at a time](../drivertest/drivertest.go) |
| no reader holds up another, or the transport | `Subscription` | [`TestStream_Subscribe`](../stream_test.go) |
| no slow handler holds up anything | the driver | [a slow handler holds up nothing else](../drivertest/drivertest.go) |
| `Get` returns nothing that is too old | `State` | [`TestState_Get`](../state_test.go) |
| a reader gets no more than `Every` | `pacer` | [`TestEvery`](../stream_test.go), [`TestPacer`](../pace_test.go) |
| `ErrNotSent` is certain | the driver, and `Client` and `Publisher`, which keep apart from it what else is in the error | [a call that is given up returns, and does not say it was not sent](../drivertest/drivertest.go), [`TestClient_Call`](../client_test.go), [`TestPublisher_Send`](../publisher_test.go) |
| what is given up before it leaves reaches nobody | the driver, which asks right before it hands anything over | [a message that is given up before it leaves does not arrive](../drivertest/drivertest.go), [a request that is given up before it leaves is not handled](../drivertest/drivertest.go), [an answer that is given up before it leaves does not arrive](../drivertest/drivertest.go) |
| a request that cannot be taken back can be given up until it leaves, and is waited for after that | `Client`, and the driver, which says when that is | [one that cannot be given up any more once it has left returns the answer](../drivertest/drivertest.go), [given up at any moment, such a call returns the answer, or was not sent](../drivertest/drivertest.go), [`TestClient_CallThrough`](../client_test.go) |
| what a decoder sends or calls, which it should not, holds up nothing for good | the driver | [what is sent or called while a message is delivered ends with its context](../drivertest/drivertest.go) |
| no request is handled twice, or kept for later | the driver. The package never sends one again, and has one wait for `Open` for a second at most | [a request is handled once at most, and never late](../drivertest/drivertest.go), [a request nobody takes is not kept for later](../drivertest/drivertest.go), [`TestHandle`](../server_test.go) |
| a subscription outlives a connection | the driver | [a lost connection ends no subscription and delays no message](../drivertest/drivertest.go) |
| so does the last message of a retained topic | the driver | [a retained topic keeps its last message through a lost connection](../drivertest/drivertest.go) |
| a last message that is deleted is gone for a `State`, and for whoever subscribes later | the driver, which says so where in the order of the messages it belongs, and `feed` | [nobody has the last message of a retained topic any more once it is deleted](../drivertest/drivertest.go), [`TestState_Get`](../state_test.go), [`TestStream_Subscribe`](../stream_test.go), [`TestEvery`](../stream_test.go) |
| a program hears that something fails, and that it is over, once each | the driver, which says so, and `endpoint`, which passes it on | [a driver that says that the connection is lost also says when it is back](../drivertest/drivertest.go), [a subscription that starts later is told whether there is a connection](../drivertest/drivertest.go), [`TestHooks`](../stream_test.go), [`TestHandle_Hooks`](../server_test.go) |
| what a broker does not let a program read or serve is said to fail, as far as the broker says so | the driver | [`TestRefused`](../examples/brokers/refused_test.go), for the two that are there. The suite has no way to have a broker refuse something |
| nothing is lost by `Close` without a word, and nothing runs after it, hooks included | the driver, and `Node`, which waits | [what Send has taken arrives although the driver closes](../drivertest/drivertest.go), [what was answered arrives although the driver closes](../drivertest/drivertest.go), [a last message that has yet to leave is not lost by closing, or that says so](../drivertest/drivertest.go), [`TestNode_Close`](../node_test.go), [`TestHandle_Answer`](../server_test.go) |

The checks are tested as well: for each there is a driver that is broken on purpose,
which it has to find ([`TestSuite_FailsAFaultyDriver`](../drivertest/drivertest_test.go),
[`TestSuite_Interrupt`](../drivertest/drivertest_test.go),
[`TestSuite_WithoutAnEndpoint`](../drivertest/drivertest_test.go)).

What nobody can promise: that anybody receives what was sent, that a handler ends, that
two programs mean the same by a name unless they share the variable that says so, how old a
message was by the time it arrived, and that a request is not late once it has left, since the
network can stand still, or the program that is to handle it.

## What can be seen from outside

| To know | there is |
|---|---|
| whether an endpoint can be used, and why not | the error of `Open`, `Err` on what was declared, and `Hooks.Unavailable` |
| that something fails that nobody waits for, and that it is over | `Hooks.Failing`, `Hooks.Recovered` |
| how old the newest message is | `State.Last`, whose `Message.At` says when it arrived |
| how many messages a reader was too slow for | `Subscription.Dropped`. How many never arrived, only a number in the messages can tell |
| how many messages there are, how long a call takes, or what is in them | [a layer](DRIVERS.md#a-layer-in-front-of-a-driver) in front of the driver, which sees every one |
| how the connection is doing | the driver itself, which `main` has made, if it has a way to ask |

The package writes no log and counts nothing on its own account. A program has a way of
its own to do both, and only it knows what is worth it.
