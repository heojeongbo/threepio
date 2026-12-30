# Changelog

## v0.5.1 — 2026-12-30

No code of the package has changed, but both drivers in `examples/brokers` have. Whoever has
copied one wants the new one. Both have one more file, `link.go`, and the MQTT driver `dial.go` as
well.

Fixed in the NATS driver:

- After some seconds without a network, what was sent before could arrive after newer messages, and
  a request could be handled half a minute late.
- If the network broke just as nats.go wrote a subscription, that one never heard anything any
  more, and was said to work. Now the driver makes each connection by itself, and has everybody
  subscribe anew.
- A network that stood still could go unnoticed for as long as the program went on sending.
- On a network of 100 KB a second, a message of 900 KB ended the connection, whether the program
  sent it or read it.
- A server that took a connection to `wss://` and then said nothing was waited for without end.
- An error of the server that nats.go does not know ended the connection for good, such as that a
  name is too long. That one is refused now.
- A request that was given up while there was no connection left all the same.
- A call could leave before the server had answered for the subscription that the answer comes in
  by. If the server refused that, somebody acted on the request, and the caller never heard of it.
  Now such a call ends with `ErrNotSent`, as it does over MQTT.
- What the program reads could be said to work before the server knew of it, or right after it was
  said to fail, with no connection there. Another error could hide that the server refuses it.
- If no connection could be made at first, whoever reads was told that there is none, and not why.
- To begin to read, to end that and to close waited until a connection was made, or something was
  written.
- A handler of the program that took its time, such as a `nats.ErrorHandler`, held up whoever was
  to hear that the connection is lost or back.

Fixed in the MQTT driver:

- One message that took its time to decode held up all the others, each request and answer, and
  that the connection was lost. What waited for that took as much memory as there was. Now each
  subscription has a queue of its own. Once 64 MB wait in it, it goes on with the newest.
- What a program sent right after it had begun to read overtook that, and was not heard.
- The last message of a retained topic could be missing if a large one was on its way. Mosquitto
  holds it back then.
- On a slow network the connection was given up while a large message was on its way, or the last
  one of each of many topics, and the next connection began with the same again. Now whatever
  arrives says that the broker is there.
- A name with a control character, or one that is too long, ended every connection. So did a
  retained message of more than 256 MB. They are refused. So did a retained message that the broker
  does not take, such as on a topic that the program may not send to, if it says so. That one is
  kept no longer.
- Two programs with the same client id ended each other's connection thousands of times a
  second. Now they wait between two attempts.
- If the broker had a keep alive of its own, the driver noticed a network that stood still only
  after as long, and never if that was 0.
- When somebody had the last message of a topic forgotten, whoever read it was said to fail.
- A connection to `mqtts://` by way of a proxy failed, or was waited for without end.
- With several brokers, `Open` returned as soon as the first of them could not be reached.
- Whoever reads was told that there is no connection, and not why the broker had ended it.
- That a topic is read both retained and not is an `errors.ErrUnsupported`.

Fixed in both:

- `Open` returned nil for an address of no use, such as `localhost:1883` over MQTT, or one with a
  port that there is none of. It says what is wrong.
- `Close` could lose the last message if something came in meanwhile. Now it waits until the broker
  has read what was sent, for up to 5 seconds. What it has not read by then is dropped, so that it
  does not arrive later.
- A message that was given up while the client library was writing something of its own left all
  the same. Over NATS it still can, if nats.go begins to write just as it is handed the message.

Changed in the MQTT driver:

- It sends the pings itself, two in each `KeepAlive`, and what else there is to write while it is
  connected. So a `PingHandler`, a `Session` or a `PublishHook` of the program has no effect any
  more.

Changed in the NATS driver:

- It calls the `nats.ConnectHandler` and the `nats.DisconnectErrHandler` of the program, which it
  had replaced. Each connection is a new one, so a `nats.ReconnectHandler` still hears of none.
- It connects only to the servers that the program names, and no more to others that they tell
  it of.
- Each message is a write of its own, since nats.go no longer gathers them. So 190,000 small ones
  go out in a second, where it was 800,000.

In the documents: that `Subscribe` does not wait for the transport, and what v0.5.0 changes for a
program that declares something without the names of the fields.

## v0.5.0 — 2026-12-29

A driver needs no change, and a program none unless it compares all of an `Endpoint` it is
told of, and not only the name, or leaves out the names of the fields as it declares something.
There is one more of them, so `Topic[Reading]{"house/door", "", true}` no longer builds, and
`Topic[Reading]{Name: "house/door", Retained: true}` does.

New:

- `Endpoint.Procedure` says that an endpoint is a procedure. A topic can have the same name,
  and the hooks, `Route.Match` and a layer were told of the two alike. It also lets a program
  have its calls on one transport and its topics on another, whatever they are called. The
  package sets it, so what they are given for a procedure is no longer equal to what the
  program has declared. A topic that says so is in the error of `Open`.

Fixed:

- In `examples/brokers`, the NATS driver never said that the server refuses a subscription or a
  procedure, and said that it works when a lost connection was back. Now the one that is
  refused fails, with what the server says, until the server takes it on a later connection.
  The others go on as before. A call whose answer the server would not let in is `ErrNotSent`.
- That driver held on to subscriptions that had ended until the server had answered for them,
  or for as long as it did not answer.
- The MQTT driver in there says why the broker refuses a subscription, and not only that.

In the documents: that `memory.Network` holds everybody to what a name was first declared as
for as long as there is the network, which patterns keep a NATS server from saying that nobody
serves a procedure, and what a broker leaves out or loses without telling anybody.

## v0.4.0 — 2026-12-29

A program needs no change, and a driver none to compile. But package `driver` asks for two
things more plainly than it did, and `drivertest` checks them, so a driver that has passed
until now may fail:

- A topic and a procedure of the same name are two endpoints, and a driver keeps them apart.
  Otherwise a message on the topic has whoever serves the procedure do something nobody
  asked for.
- A subscription that starts later is told of the connection as well, and not only those that
  were there when it was lost or came back: `Fail` while there is none, and `Recover` once the
  subscription is in place.

`drivertest` also finds more of what a driver was not to do before: to be held up by something
that was given up, or by a call that is given up just as its answer arrives; to say that an
answer did not get out when it has; to deliver an old message to a late subscriber a moment
after it has started; and to leave out the last message of a retained topic for one who joins
somebody that has heard it already.

Fixed:

- In `examples/brokers`, a message on a topic was handled as a request to the procedure of the
  same name. Requests and answers now have names of their own on the broker, so a program with
  the driver from before does not understand one with this. A topic of such a name is refused,
  and a pattern no longer receives them.
- In `examples/brokers`, a `Stream` that nobody was subscribed to when a lost connection came
  back went on failing, for whoever subscribed then, until a message arrived.
- The NATS driver in there could say of a subscription that it works before the server knew
  of it, if it started just as a lost connection came back.
- The MQTT driver in there kept the last messages of a retained topic that nobody read any
  more, and all of them after `Close`.
- `drivertest` took a message that was still on its way for an old one, and failed a driver
  that was only slow. It closed one now and then while a request was still being answered,
  which the package never does, so that a driver that relies on it could fail or crash. And
  it passed one now and then that does not wait, when a subscription is stopped, for the
  message that is just being delivered. With a `Pattern` and no `Topic` it failed every driver.

In the documents: that a layer which is there to keep something from happening is safer
without `Next`, how long `Open` over NATS can take to give up, that a NATS server does not
say that nobody serves a procedure as long as somebody reads everything, that `Close` does
not wait for what `Hooks.Unavailable` is told of something declared after it has begun, that
`Subscription.Dropped` does not count what never arrived, and that a state falls behind without
a word if its messages take longer to decode than they take to come.

## v0.3.0 — 2026-12-28

A program needs no change. A driver that can call does not compile until it has one:

- `driver.Call` returns the answer as a `Message` and leaves it to the package to decode.
  Where it ended in `return codec.Unmarshal(data, res)`, it now ends in
  `return driver.Encoded{Topic: ep.Name, Data: data, Codec: codec}, nil`. The answer is
  the caller's by then, so what it refers to must not be used for another one.

Fixed:

- A call whose answer could not be decoded matched `ErrNotSent` if that was what the
  program's own decoder failed with, although the request had been acted on. So did one
  that was refused, if the driver passed on such an error of the handler. Whoever asked
  again because of that could have it done twice. The error of a call now says one thing
  of its request at most, whatever else is in it.
- `Hooks.Unavailable` could be called after `Close` had returned, by an `Open` that was
  still at it.
- `Open` could succeed although its context had ended on the way, or before, if the driver
  did not look at it. The node was open then, and received.
- `examples/udp` could send a message whose context had ended while it was encoded, or
  while it waited for its turn.
- A pattern remembered each topic it could not decode although no hook wanted to hear of
  it, and after `Close`.
- A program whose own decoder made a call on the network in `memory` stood still for good,
  and everybody else on that network with it.
- `memory` and `examples/udp` could say of a message or a request that could not be encoded
  that it was refused, if that was what the program's own encoder failed with.
- `memory` handed over an answer although the node that closed had given it up.
- `Mux` went on to open the next driver after its context had ended.
- `Close` did not wait for a hook that was being told of an endpoint declared after `Open`.
- One more check of `drivertest` could fail on a busy machine with nothing wrong.

New:

- `driver.NotSent` returns an `ErrNotSent` with the reason for it, and keeps out of it what
  the reason says of another request. Use it instead of `fmt.Errorf("%w: %w", …)`.
- [`examples/brokers`](examples/brokers), a module of its own, has a driver for MQTT 5 and
  one for NATS, and checks them on real brokers.

Different:

- `drivertest` gives up messages, requests and answers before they leave. The first two
  have to be `ErrNotSent`, and none may arrive then or be kept. It decodes the answers to
  several calls only once it has all of them, so a driver that reads them into one buffer
  fails. It sends and calls from within a sink, which has to end with its context. And it
  reads a topic by a pattern and by its name in one program, which may hear nothing twice.
- `Open` looks at its context before it opens the transport and after that, so a driver
  has to do so only while it waits for something.

In the documents: what may be in an error besides what it says of the request, when the
hooks are over, until when the context of `Open` matters, that a decoder must not use the
transport and where to do that instead, that `Recovered` does not mean that a message has
arrived, that a `Stream` can fail as late as `Subscribe`, and what a layer has to implement
that forbids something.

## v0.2.0 — 2026-12-28

Two names have changed, so a program does not compile until it uses the new ones:

- `Service` is `Procedure`. The word belonged to some transports and meant something
  else on others.
- `drivertest.Suite.Service` is `Suite.Procedure`.

`driver.Sink` and `driver.Handler` have one more method, `Recover`. A driver calls
them and needs no change to compile. What implements one itself, such as a sink in a
test, needs the method.

Fixed:

- The error of a call whose context was cancelled with the error of another request
  matched that one too: `ErrNotSent`, for example, although this call had been sent.
  Whoever asked again because of that could have it done twice.
- A `State` that could not be received kept what had arrived before that was known, even
  after `Close`.
- Declaring a topic on one goroutine while another one opened the node was a data race.
- With `Every`, a pattern remembered each topic it had ever found, and a message that
  waited for its turn was held on to after `Close`.
- One topic of a pattern whose messages could not be decoded was said to fail and to
  work again over and over, with each message of the others. Now each fails and recovers
  for itself, and the hooks are given its own name.
- `memory` handed over a message or a request although its context had ended while it was
  encoded.
- `examples/udp` did not give up a write when its context ended. One that was stuck kept
  the node from closing.
- Two checks of `drivertest` could fail on a busy machine with nothing wrong.

New:

- `Hooks.Recovered` says that an endpoint `Hooks.Failing` was told of works again.
- `Sink.Recover` and `Handler.Recover`, for a driver to say that a lost connection is
  back. One that reports the loss has to report the end of it, which `drivertest`
  checks.
- `memory.Network.Interrupt` loses the connection of every program on the network
  until it is mended, for a test of what a program does then.
- [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md): how the package works inside.

Different:

- A `Procedure` that is `Retained` is in the error of `Open`. It meant nothing before.
- `drivertest` gives up calls, and has handlers fail, with the error of another request.
  A driver that returns `context.Cause(ctx)`, or the handler's error as it is, fails.
- What the hooks are told of one endpoint is told in the order in which it happened.
  A request that is handled well while the transport reports that none arrives does
  not count as recovered.
- `Under("")` leaves a name as it is.
- The names in the documents have no slash in front. A name may have one, as before.

In the documents: whose a message is and how to copy one, from when the age of a
`State` counts, what a lost connection does to it, how two programs agree on a type,
how to leave without a handler that does not end, and what a driver has to say about
its connection.

## v0.1.0 — 2026-12-28

The first version.

- `Node`, `State`, `Stream`, `Publisher`, `Client` and `Handle`: what a program
  declares, over whatever transport it is given.
- `Mux`: several transports as one.
- Package `driver`: what a transport implements.
- Package `memory`: a transport within the process, for tests.
- Package `drivertest`: checks that a driver keeps its side.
