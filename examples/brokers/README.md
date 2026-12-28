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
which is a network that takes nothing any more without anybody being told. CI runs all of this.

Each broker has a container of its own, on a free port of 127.0.0.1. If a run is broken off
they stay, and `docker rm -f $(docker ps -aq --filter label=threepio)` removes them.

## What an endpoint becomes

| | MQTT 5 | NATS |
|---|---|---|
| The topic `house/door` | the topic `house/door`, at QoS 0 | the subject `house.door` |
| The patterns `house/{name}` and `house/{rest...}` | `house/+` and `house/#` | `house.*` and `house.>` |
| `Retained` | a retained message, which the driver sends again on every connection | refused |
| A procedure | a topic, with a response topic and correlation data, read by a shared subscription | a subject, with a reply subject, read by a queue group |
| An error of the handler | an answer that has it as text, with the user property `outcome: refused` | an answer that has it as text, with the header `Outcome: refused` |
| A procedure nobody serves | `ErrNoAnswer`, once the caller gives up | `ErrNotSent`, at once |
| Names that are refused | with a `+`, a `#` or a NUL, not in UTF-8, or beginning with `$` | with a `.`, a `*`, a `>` or a space, with an empty part, or beginning with `$` |

## What it took

Most of what these drivers do is there because of what a client library or a broker does by
itself:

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
  a flush.
- **It says that a request has failed that somebody may be at.** That is what nats.go means
  by `ErrDisconnected`. It is not `ErrNotSent`, so the driver pairs requests and answers by
  itself, and one that was on its way when the connection was lost ends as `ErrNoAnswer`.
- **It gives up.** nats.go does so after 60 attempts to connect, and as soon as a server has
  turned the program away twice.

## Limits

- Topics and procedures share the names of the broker, so the pattern `{all...}` receives
  requests and answers too.
- An MQTT broker need not know shared subscriptions and subscription identifiers, and these
  drivers need both. It may also send a message once for all the subscriptions of a program
  that it matches, where Mosquitto sends one for each. The client library keeps one of the
  identifiers then, so if the program reads the topic by name and by pattern, one of the two
  hears nothing.
- A network that stands still is noticed after about 10 seconds over MQTT, which is twice the
  `KeepAlive`, and after about 6 over NATS, which is up to the `PingInterval` and the
  `FlusherTimeout`. A program can set all of these. If a message is stuck on its way, `Close`
  can take as long.
- MQTT takes a retained message of no bytes for the wish to have none kept, so one is refused.
  One that is larger than the broker takes is refused as well. If it is sent before the first
  connection nobody knows that yet, and the driver drops it when it does.
- That a program may not read a subject, a NATS server says to its `nats.ErrorHandler` only.
  The endpoint is not said to fail.
