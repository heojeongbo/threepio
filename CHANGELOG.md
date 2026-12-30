# Changelog

## v0.6.0 — 2026-12-31

A program needs no change, and a driver none to compile. But package `driver` asks for three things
that it did not, or not as plainly, and `drivertest` checks them. So a driver that has passed until
now may fail. It is to say what becomes of the last message of a retained topic once somebody has
deleted it, to have `Close` say so if something may be lost, and to ask `driver.Leaving` right before
a request leaves.

New:

- `Client.CallThrough` is for a request that cannot be taken back once it has left, such as one that
  switches a machine off. Until then it can be given up like any other. After that it waits for what
  becomes of the request, for no longer than the client's timeout. When that is a driver says with
  `driver.Leaving`. On one that does not, `CallThrough` is `Call`.
- `ErrUnserved` is why a request was not sent if nobody serves the procedure. It comes with
  `ErrNotSent`, so whoever asks for that finds it as before. The network in memory says so, and the
  driver for NATS. An MQTT broker does not know.
- `driver.Deleted` says of a retained topic that its last message is gone, as whoever looks after a
  broker can have it. It is a message that keeps its place among the others. After it a `State` has
  none, whoever subscribes later does not hear the one that is gone, and what waited for `Every` is
  not handed out. Until now a program went on with it, and only somebody who asked the broker anew
  heard nothing. A subscription that was there before is not told, and the package still has no way
  to delete a message itself.
- `memory.Network.Delete` does that in a test, and `drivertest.Suite.Delete` says how others do it
  on the transport of a driver.
- `drivertest` has 99 checks, and had 35. Of 94 drivers that were wrong on purpose and passed, it
  finds 90 now. With `Suite.Encoding` it has something happen just as a message is encoded, such as
  that the program gives it up, and `drivertest.Codec` is a codec that does that. A driver for a
  transport on which it is settled beforehand who serves what can be checked as well.
- The `Close` of a driver, and with it that of a `Node`, returns an error if something that was
  sent may not have arrived, as far as the driver can tell: the connection was lost just then, the
  broker did not say in time that it had read all of it, or no broker has got the last message of a
  retained topic.

Fixed:

- `Mux` went on using the slice of routes that it was given. If the program put the driver of another
  node into the same slice, closing the first node closed that one, and left its own open.
- An answer that did not get out as the node closed was lost without a word: whoever had asked heard
  nothing, and neither did the program that had done what was asked. So was what had been sent just
  before, if the connection was lost while the node waited for a handler. Now `Close` returns an error
  for both.
- A request that arrived while a node was opening waited for that, however long it took, and was
  handled then, although nobody waited for the answer any more. That can take long if the node has
  several transports, one of which takes its time. Now such a request is refused after a second.
- If a driver said that an answer had been lost with a connection, and there was another one by then,
  the procedure was said to fail until the next request. And one whose responses could not be sent
  was said to work again whenever it refused a request.
- If the decoder of a program panicked while the program subscribed, and it went on all the same, the
  topic was received from then on, whether anybody read it or not.
- `Message.At` was the time when `Hooks.Recovered` had returned, if a message was what ended a
  failure, and not that when it arrived.
- `Mux` without a fallback panicked in `Open`. Now it refuses what no route matches. And `Under` made
  a name of none, which `Open` did not find.
- If an answer came just as whoever had asked gave up, the network in memory left it to chance which
  of the two they heard. Now it is the answer.
- The driver for UDP in `examples` handed on what its socket had kept from before it was opened.

Both drivers in `examples/brokers` have changed as well. Whoever has copied one wants the new one.

Fixed in both:

- A request that the broker gave to a program just as that closed got no answer. Now the driver
  withdraws what it serves before anything else, and answers what has come by then.
- `Close` said nothing if the broker had not read all that was sent by the time that it gave up, or if
  the connection was lost just then. Now it returns an error.
- The options of the NATS driver, and the servers, the password and the will of the MQTT driver, were
  read from what is the program's once the driver opened. A program that used the same slice again,
  for another driver, had both connect the same way.
- A procedure that the broker had just refused could be said to work again, if a request from before
  that was handled only then.

Fixed in the MQTT driver:

- A network that took nothing any more, and still brought something, was never given up. Each
  `Send` waited until its context ended, and the program was not told that anything was wrong. Now
  the connection is over if 64 KB have not left within one and a half times `KeepAlive`, whatever
  comes in.
- When somebody had the last message of a topic deleted, whoever had read it went on with it. And a
  message of no bytes on a retained topic was taken for that and left out, whether it was meant so
  or not.
- A program with an `AuthMethod` and no `AuthHandler` panicked once the broker had let it in.
- From the second connection on, a broker began with what nobody read any more, and some did not let in
  a program without a client id.
- On a broker that sends a message once for all the subscriptions that it matches, a program that also
  read a pattern such as `{all...}` got no answers.
- An attempt to connect had 2 seconds, so where that takes longer there never was a connection. Now it
  has 10, unless the program says otherwise. `Open` still waits for no more than 2.
- What was sent on several retained topics while there was no connection left in any order after that, and
  could arrive after something newer.
- A retained message that was given up while it was being written was kept for the next connection.
- A request that asks for its answer on an impossible topic ended the connection of whoever answered it.
- If a broker was in the middle of an exchange at QoS 2, `Close` took 5 seconds.
- The error of an attempt to connect had the password in it, if that is part of the address.
- `Open` returned nil for the address of a websocket with a user in it, which cannot be connected to.
- Each connection left 100 to 200 bytes behind.

Fixed in the NATS driver:

- What the `nats.ErrorHandler`, or another handler of the program, had yet to hear of took as much
  memory as there was, if it needed longer for one than it took until the next. Now no more than
  1000 of them wait. After that it hears how many errors it has missed, and what has become of the
  connection in the end.
- A program that stood still for some seconds just as it was sending something lost its connection,
  although nothing was wrong with it.
- If the first of several servers refused the program and the next took it, `Open` waited until its
  context ended, and after that every call ended with `ErrNotSent`.
- After some errors, such as one of JetStream if the program uses the connection for that as well,
  nobody who began to read or to serve later was told that it works.
- If the server ended the connection while something was being written, the program heard of a broken
  pipe, and not why, such as that the message was too large. And one whose credentials had expired
  heard of the end of a file.
- A message on a subject with a `/` in it, which no program with this driver sends, arrived under the
  name of another topic.
- `Open` returned nil for options that contradict each other, such as a `nats.UserInfo` and a
  `nats.UserInfoHandler`.
- A `nats.CustomDialer` that had a `DialContext` from another type was not asked for connections. A
  `nats.DisconnectErrHandler` never heard why one was lost, and `nats.NoCallbacksAfterClientClose` made
  no difference. And a server at a `tls://` address was tried again after 100 milliseconds instead of
  a second.

In the documents: how to write a call, and what a driver throws away as it opens; that a request which
has left can still be late, and that one of several servers refuses some as it closes; what NATS servers
and MQTT brokers do that no driver can make up for; what a broker does not say of a message that is
gone, why a broker that stops to read on purpose is given up, that the last message of a topic arrives
once more after a lost connection, what `Open` cannot find, what an error means that is none of the
three, and some sentences that promised more than there is.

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
