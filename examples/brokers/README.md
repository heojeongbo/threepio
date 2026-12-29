# Real brokers

Two drivers that connect threepio to a broker, and the tests that check them on one:

| Driver | Over | Checked on |
|---|---|---|
| [`mqttdriver`](mqttdriver/mqtt.go) | MQTT 5, with [paho.golang](https://github.com/eclipse/paho.golang) | Mosquitto 2.1.4 |
| [`natsdriver`](natsdriver/nats.go) | NATS without JetStream, with [nats.go](https://github.com/nats-io/nats.go) | nats-server 2.15.4 |

[`examples/udp`](../udp/udp.go) shows how small a driver can be. These show what it takes to
keep what package [`driver`](../../driver/driver.go) asks for when there is a connection to
lose. They are examples, and not packages to depend on: copy the one you need and make it
yours. They are a module of their own, so that threepio needs neither client library.

## Run the tests

```sh
cd examples/brokers
go test -race ./...                      # needs docker
go test -race ./mqttdriver ./natsdriver  # does not
```

[`TestDriver`](brokers_test.go) runs package `drivertest`. It loses the connection by killing
the broker, and starts that again with nothing of what it knew.
[`TestStandstill`](brokers_test.go) and [`TestShortStandstill`](brokers_test.go) pause it,
which is a network that takes nothing any more without anybody being told.
[`TestRecover`](recover_test.go) has thousands of subscriptions come and go while the
connection is lost again and again, and holds the driver to what it says to each of them.
[`TestRefused`](refused_test.go) has the broker refuse some of what the program reads and
serves, and later allow it. CI runs all of this.

Each broker has a container of its own, on a free port of 127.0.0.1. If a run is broken off
they stay, and `docker rm -f $(docker ps -aq --filter label=threepio)` removes them.

## What an endpoint becomes

| | MQTT 5 | NATS |
|---|---|---|
| The topic `house/door` | the topic `house/door`, at QoS 0 | the subject `house.door` |
| The patterns `house/{name}` and `house/{rest...}` | `house/+` and `house/#` | `house.*` and `house.>` |
| `Retained` | a retained message, which the driver sends again on every connection | refused |
| The procedure `house/valve` | the topic `requests/house/valve`, read by a shared subscription. A request has a response topic, which begins with `answers/`, and correlation data | the subject `requests.house.valve`, read by a queue group. A request has a reply subject, which begins with `_INBOX` |
| An error of the handler | an answer that has it as text, with the user property `outcome: refused` | an answer that has it as text, with the header `Outcome: refused` |
| A procedure nobody serves | `ErrNoAnswer`, once the caller gives up | `ErrNotSent`, at once, unless [somebody reads the subject](#limits) that the request goes to |
| Names that are refused | with a `+`, a `#` or a NUL, not in UTF-8, or beginning with `$` | with a `.`, a `*`, a `>` or a space, with an empty part, or beginning with `$` |
| and for a topic | beginning with `requests/` or `answers/` | beginning with `requests/` or `_INBOX` |

## What it took

Most of what these drivers do is there because of what a client library or a broker does by
itself:

- **It has one kind of name.** A topic and a procedure that are both called `house/valve`
  would be one, and whatever is published on the topic an order to whoever serves the
  procedure. So requests and answers travel under names that no topic can have, and what
  does not say where its answer goes is no request. It also lets a broker allow somebody
  the one and not the other.
- **It keeps what is sent without a connection.** nats.go has 8 MB for that, and sends it
  when the caller has long given up. The driver sets that to nothing. MQTT keeps messages
  from QoS 1 on, so everything is sent at QoS 0.
- **It writes for as long as the network takes.** Neither library ends a write when the
  context does. On a network that stood still, a `Send` with 100 milliseconds took 9 seconds
  over MQTT and 5 over NATS. So a goroutine does the writing, one message at a time, and a
  `Send` waits for that or for its context. What comes next waits until it is done, and so
  overtakes nothing.
- **It sends a message for each subscription.** A program that reads a topic by its name and
  by a pattern as well gets each message twice over MQTT. Whoever compares the names then
  hands both on to both. So each subscription has an identifier, which says for which of them
  a message is.
- **It is connected before it is subscribed.** What somebody sends in between is lost. So
  `Recover` waits for the broker to confirm the subscriptions, and over NATS for the answer to
  a flush. That goes for each one that starts later as well, and one that starts while the
  server is being asked waits for the next answer. However many come and go, there is one
  question at a time.
- **It takes the connection and refuses a subscription.** The program may not read that, or
  there are too many. An MQTT broker says so in its answer to the subscription. A NATS server
  says so before it answers the flush, but nats.go passes that on from a goroutine of its own,
  to the error handler of the connection, with the subject in the text and nowhere else. So the
  driver has a handler in front of that of the program. It has whoever reads the subject fail,
  and `Recover` waits until it has heard of everything that the server refused before its answer.
- **It sends a retained message to a subscription once.** So the driver keeps the last one of
  each topic for whoever else in the program comes to read it, for as long as anybody does.
- **It says that a request has failed that somebody may be at.** That is what nats.go means
  by `ErrDisconnected`. It is not `ErrNotSent`, so the driver pairs requests and answers by
  itself, and one that was on its way when the connection was lost ends as `ErrNoAnswer`.
- **It gives up.** nats.go does so after 60 attempts to connect, and as soon as a server has
  turned the program away twice.

## Limits

- The pattern `{all...}` receives neither requests nor answers, but the broker sends them all
  the same, and the driver drops them. With a `nats.CustomInboxPrefix` that does not begin
  with `_INBOX`, it takes the answers for messages.
- A NATS server says that nobody serves a procedure if nobody reads the subject of the
  request. Whoever does may be no server of it: a pattern that begins with a word, such as
  `{all...}` or `{site}/house/valve`, matches `requests/house/valve` as well, in any program
  on that server. As long as somebody reads one, such a call ends as it does over MQTT, with
  `ErrNoAnswer` once the caller gives up. Nobody knows more: the request was sent.
- What a broker refuses, the driver asks for again on the next connection, and over MQTT also
  whenever the program begins or ends another subscription. If it is allowed while the program
  is connected, the endpoint goes on failing until then.
- Not all that a program may not read is refused. A NATS server leaves out a subject that is
  denied within a pattern that is allowed. Mosquitto with an `acl_file` takes every
  subscription, and leaves out what the program may not have. Nobody is told, so the endpoint
  is not said to fail.
- A NATS server that refuses a subscription because the program has as many as its
  `max_subscriptions` allows does not say which. So all that it has not answered for by then
  are said to fail, and the driver says of none that it works until there is another
  connection.
- What a program may not send is lost, and `Send` returns nothing. A NATS server says so to
  the `nats.ErrorHandler` of the program, and Mosquitto says nothing, since there is no answer
  to a message at QoS 0. Such a call ends with `ErrNoAnswer`.
- In a cluster of NATS servers, the one that a program is connected to confirms a
  subscription. The others hear of it a moment later, and what is sent to one of them before
  that is lost.
- A program that takes longer to decode the messages of a topic than they take to come falls
  behind, and is not told. The rest waits: over NATS in the client library, which has 64 MB
  for each subscription and after that drops the newest and tells its `nats.ErrorHandler`,
  and over MQTT on the network and at the broker. With 1000 messages a second that took 2
  milliseconds each, a state was 26 seconds behind after 51, and took what it had for new.
- An MQTT broker need not know shared subscriptions and subscription identifiers, and these
  drivers need both. It may also send a message once for all the subscriptions of a program
  that it matches, where Mosquitto sends one for each. The client library keeps one of the
  identifiers then, so if the program reads the topic by name and by pattern, one of the two
  hears nothing.
- An `Open` over NATS that is given up still waits for the attempt to connect that is under
  way, since nats.go takes no context for it. That can take as long as the `nats.Timeout` of
  the program, or 2 seconds if it sets none, and longer if there are several servers to try.
- A network that stands still is noticed after about 10 seconds over MQTT, which is twice the
  `KeepAlive`, and after about 6 over NATS, which is up to the `PingInterval` and the
  `FlusherTimeout`. A program can set all of these. If a message is stuck on its way, `Close`
  can take as long.
- Mosquitto holds a small packet back until the one before it has been acknowledged, which can
  take 40 milliseconds. One call at a time took 0.8 milliseconds, and two at once took 42 each.
  With `set_tcp_nodelay true` in its configuration they took 0.7.
- MQTT takes a retained message of no bytes for the wish to have none kept, so one is refused.
  One that is larger than the broker takes is refused as well. If it is sent before the first
  connection nobody knows that yet, and the driver drops it when it does.
