# Real brokers

Two drivers that connect threepio to a broker, and the tests that check them on one:

| Driver | Over | Checked on |
|---|---|---|
| [`mqttdriver`](mqttdriver/mqtt.go) | MQTT 5, with [paho.golang](https://github.com/eclipse/paho.golang) | Mosquitto 2.1.4 |
| [`natsdriver`](natsdriver/nats.go) | NATS without JetStream, with [nats.go](https://github.com/nats-io/nats.go) | nats-server 2.15.4 |

[`examples/udp`](../udp/udp.go) shows how small a driver can be. These show what it takes to
keep what package [`driver`](../../driver/driver.go) asks for when there is a connection to
lose, which is what most of each is about, and all of its `link.go`. They are examples, and
not packages to depend on: copy the folder of the one you need and make it yours. They are a
module of their own, so that threepio needs neither client library.

## Run the tests

```sh
cd examples/brokers
go test -race ./...                      # needs docker
go test -race ./mqttdriver ./natsdriver  # does not
```

Run them without `-race` as well. It slows a program down, which can hide that one thing overtakes
another.

[`TestDriver`](brokers_test.go) runs package `drivertest`. It loses the connection by killing
the broker, and starts that again with nothing of what it knew.
[`TestStandstill`](brokers_test.go) and [`TestShortStandstill`](brokers_test.go) pause it,
which is a network that takes nothing any more without anybody being told.
[`TestRecover`](recover_test.go) has thousands of subscriptions come and go while the
connection is lost again and again, and holds the driver to what it says to each of them.
[`TestOutage`](recover_test.go) has them come while the network carries nothing any more and
nobody is told.
[`TestRefused`](refused_test.go) has the broker refuse some of what the program reads and
serves, and later allow it. CI runs all of this on the versions above. It passes on Mosquitto
2.0.23 too, with the `max_packet_size 2000000` in its configuration that is the default of
2.1.4, and on nats-server 2.10.29.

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
| A procedure nobody serves | `ErrNoAnswer`, once the caller gives up | `ErrUnserved`, at once, unless [somebody reads the subject](#limits) that the request goes to |
| Names that are refused | with a `+`, a `#`, a control character or a code point that is no character, not in UTF-8, beginning with `$`, or of more than 65,511 bytes or 190 parts | with a `.`, a `*`, a `>` or white space, with an empty part, beginning with `$`, or of more than 3,500 bytes |
| and for a topic | beginning with `requests/` or `answers/` | beginning with `requests/` or `_INBOX` |

## What it took

Most of what these drivers do is there because of what a client library or a broker does by
itself:

- **It has one kind of name.** A topic and a procedure that are both called `house/valve`
  would be one, and whatever is published on the topic an order to whoever serves the
  procedure. So requests and answers travel under names that no topic can have, and what
  does not say where its answer goes is no request. It also lets a broker allow somebody
  the one and not the other.
- **It connects again, and does not say what got lost.** If the network breaks while nats.go
  writes, it drops that and goes on with the next connection, and it can have been a
  subscription. Nobody ever hears anything of that one again, and it is said to work. What is
  sent meanwhile it keeps, 8 MB of it, and sends it when the caller has long given up. Whoever
  subscribes waits until it has dialed. And it does not try again after some of what a server
  can say. So here it makes one connection and no more. The driver makes the next one, and has
  everybody subscribe anew. MQTT keeps messages from QoS 1 on, so everything is sent at QoS 0.
- **It connects again at once.** autopaho waits only if the last attempt has failed. A broker
  ends the connection of a program when another one with the same client id connects, and that
  one connects again as well. So two of them took it from each other thousands of times a
  second. The driver has the program wait then too, unless the connection has lasted that long.
- **It writes for as long as the network takes.** Neither library ends a write when the
  context does. On a network that stood still, a `Send` with 100 milliseconds took 9 seconds
  over MQTT and 5 over NATS. So a goroutine does the writing, one message at a time, and a
  `Send` waits for that or for its context. What comes next waits until it is done, and so
  overtakes nothing. nats.go writes something of its own as well, such as to ask whether the
  server is there. So the driver waits until that is done, and only then hands over a message
  that has not been given up by then. If nats.go begins to write at that very moment, the message
  waits for it and leaves later, as one does that the network holds up itself. `Send` does not say
  `ErrNotSent` of either. Over MQTT the driver writes all of that itself.
- **It hands on everything from one goroutine.** With autopaho, one message that takes its time
  to decode held up every request and answer, and that the connection was lost was said 2.4
  seconds late. So each subscription of the program has a queue there, and a goroutine for as
  long as there is something in it. nats.go has one for the messages of each subscription, and
  one for everything else. So whoever is told something else has a queue there as well, and so
  have the handlers of the program: one of them may call something, and wait for the answer.
  What somebody has yet to hear is dropped if the connection is lost again. Otherwise they would
  hear of the past, and ever later.
- **It ends the connection while something comes in.** The system then throws away what it has
  yet to send, and that can be the last message. So the driver first has the broker answer once
  more: over MQTT that it sends nothing any more, and over NATS a flush. If no answer comes, `Close`
  says that something may be lost.
- **The system goes on with a connection that is over.** It tries for a minute or more to send what
  was written on it. If the network is back by then, a server that still takes the connection for
  alive gets that after what was sent on the next one. So after 20 seconds without a network, 50 of
  664 messages came after newer ones over NATS, up to 27 seconds late. So when the driver gives up a
  connection, it has the system drop the rest. If the program makes the connections itself, they
  need `SetLinger` for that, or `NetConn` to get at the one that has it.
- **It takes a slow network for a dead one.** It asks the broker now and then whether it is there,
  and ends the connection if no answer comes in time. But the question waits behind all that the
  program has sent before, and the answer behind all that the broker has. If that is the last
  message of a retained topic, the next connection begins with the same again: one of 1.9 MB never
  got through a network of 100 KB a second, in 15 connections and 80 seconds. So the driver takes
  whatever comes in for an answer, even a part of a message. It writes in pieces, and if the
  network holds one up, it waits as much longer for the answer. But what comes in says nothing of
  what is to leave: a network can carry one way only. So if it does not take a piece in time, the
  connection is over as well. And the driver has the system keep only 128 KB of what is written,
  since nobody is told how long that takes. If the program itself has stood still, as on a virtual
  machine that was paused, nobody has asked the broker for all that time. So before the driver
  gives up a connection, the program has half a second to ask, and to read what has come meanwhile.
  The driver has clocks of its own for all this: a connection that a program makes, such as one by
  way of SSH, need not know of deadlines. But whoever reads or writes on it must not wait any more
  once it is closed, as `net.Conn` says. On the one that an `ssh.Client` returns they do for as
  long as the network stands still, and then the driver does as well. So have its `Close` close the
  client too.
- **It keeps a session.** An MQTT broker keeps what a program has subscribed to, and what it has yet to
  send for that, if the program asks for it. autopaho does so from the second connection on, for the
  client library to go on where it was. Then what nobody reads any more would arrive before anything
  else, and a program without a client id may not be let in. So each connection begins afresh.
- **It waits for a broker that says nothing.** A broker, or what is in front of it, can take a
  connection and then say nothing. nats.go waited for good then if it was to encrypt one to
  `wss://`, and autopaho if one to `mqtts://` went by way of a proxy. So the driver ends each one
  that is not there in time.
- **It sends a message for each subscription.** A program that reads a topic by its name and
  by a pattern as well gets each message twice over MQTT. Whoever compares the names then
  hands both on to both. So each subscription has an identifier, which says for which of them
  a message is.
- **It gives requests to a program that closes.** Each goes to one of the programs that serve the
  procedure, and the broker does not know that this one is about to end. So before the driver
  disconnects it withdraws what it serves, and answers what has come by then.
- **It is connected before it is subscribed.** What somebody sends in between is lost. So
  `Recover` waits for the broker to confirm the subscriptions, and over NATS for the answer to
  a flush. That goes for each one that starts later as well, and one that starts while the
  server is being asked waits for the next answer. However many come and go, there is one
  question at a time. The answer to a call would be lost as well, so each ends with `ErrNotSent`
  until the broker has confirmed the subscription that answers come in by.
- **It lets a message overtake a subscription.** A program that begins to read and then sends
  something may wait for what comes of that. So before anything is sent, the broker is told of all
  who have begun to read by then. autopaho does not say when it has written a subscription, so the
  driver writes that itself as well.
- **It takes the connection and refuses a subscription.** The program may not read that, or
  there are too many. An MQTT broker says so in its answer to the subscription. A NATS server
  says so before it answers the flush, but nats.go passes that on from a goroutine of its own,
  to the error handler of the connection, with the subject in the text and nowhere else. So the
  driver has a handler in front of that of the program. It has whoever reads the subject fail,
  and `Recover` waits until it has heard of what went wrong last before the server answered. Some
  errors of nats.go are the same each time, such as that of a message with a bad header. So once
  something has gone wrong the driver asks the server twice, and that is how long nats.go has to pass
  it on. Should it need longer, somebody who is refused is said to work for a moment.
- **It sends a retained message to a subscription once.** So the driver keeps the last one of
  each topic for whoever else in the program comes to read it, for as long as anybody does.
- **It says with a message that there is none any more.** Whoever looks after an MQTT broker can
  have it forget the last message of a topic. Those who read the topic get one of no bytes then.
  Taken for a message it is none that can be decoded, and if it is left out they go on with what
  has been deleted. But any message can be of no bytes. So the driver asks for Retain As Published,
  with which the broker says of which kind it is, and hands on a `driver.Deleted` to those who read
  the topic as a retained one. It does so even to somebody who falls behind and misses the messages
  around it, if they have been told of the one that is gone.
- **It holds back the last message of a topic.** If Mosquitto is asked for a topic while something
  else still waits for the network, it sends the last message of that only with whatever comes next
  ([reported](https://github.com/eclipse-mosquitto/mosquitto/issues/3771), and not mended yet). That
  can be nothing. A program that began to read a picture of 300 KB and the state of a door at the
  same time heard nothing of the door in 20 of 20 runs, with a broker on a system that kept 128 KB
  of what it wrote. So once the broker has answered for everything, the driver asks for one such
  topic once more.
- **It says that a request has failed that somebody may be at.** That is what nats.go means
  by `ErrDisconnected`. It is not `ErrNotSent`, so the driver pairs requests and answers by
  itself, and one that was on its way when the connection was lost ends as `ErrNoAnswer`.
- **It does not say that a message is too large.** autopaho hands it to the broker, which ends
  the connection. If the message is retained, that goes for each connection that begins with
  it. So the driver looks before it sends one. A broker may end it for another reason as well,
  such as a topic that the program may not send to, and it does not say for which message. So on
  the next connection the driver has it confirm each one that is kept. If it ends the connection
  instead, that one is kept no longer. It can do that while the rest of the message is still being
  written. So if that fails, the driver first reads what the broker has said.

## Limits

- The pattern `{all...}` receives neither requests nor answers, but the broker sends them all
  the same, and the driver drops them. With a `nats.CustomInboxPrefix` that does not begin
  with `_INBOX`, it takes the answers for messages.
- A NATS server says that nobody serves a procedure if nobody reads the subject of the
  request. Whoever does may be no server of it: a pattern that begins with a word, such as
  `{all...}` or `{site}/house/valve`, matches `requests/house/valve` as well, in any program
  on that server. As long as somebody reads one, such a call ends as it does over MQTT, with
  `ErrNoAnswer` once the caller gives up. Nobody knows more: the request was sent.
- A program that closes goes on being given requests until the last of its handlers has returned, and
  refuses them. Nobody hands them to another program that serves the procedure.
- A request that has left can be handled late, if the network stands still, or the program that serves
  it. When that program was stopped for 45 seconds, it handled a request 45 seconds after it was sent.
  Whoever asked had `ErrNoAnswer` by then.
- A NATS server goes on giving requests to a connection that is gone without a word, as when a machine
  gets another address, until it notices. That takes three to four times its `ping_interval`, which is
  6 to 8 minutes unless its configuration says otherwise. Until then half of the requests to a procedure
  that the program serves on its next connection end with `ErrNoAnswer`.
- A stream of JetStream that keeps requests, such as one on `requests.>`, tells whoever has sent one that
  it has kept it, and the caller takes that for the answer. So have the stream say nothing, with `no_ack`.
- With `no_header_support: true` in its configuration, a NATS server cannot say that nobody serves a
  procedure, nor can a program say that it refuses a request. Such a call ends with `ErrNoAnswer`.
- What a broker refuses, the driver asks for again on the next connection, and over MQTT also
  when somebody else in the program begins or ends to read the same. If it is allowed while the
  program is connected, the endpoint goes on failing until then.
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
  that is lost. The driver connects to those that the program names, and to no other that a
  server tells it of. So name all of them. A `nats.DiscoveredServersHandler` hears of nothing.
- A program that takes longer to decode the messages of a topic than they take to come falls
  behind, and is not told. The rest waits, up to 64 MB for each subscription, and over NATS no
  more than half a million messages. After that nats.go drops the newest and tells the
  `nats.ErrorHandler`, and over MQTT the driver drops all that waits and goes on with the newest,
  and with the last message of each retained topic. With 1000 messages a second that took 2
  milliseconds each, a state was 26 seconds behind after 51, and took what it had for new. What
  waits when the connection is lost is dropped as well.
- A handler of the program over NATS, such as the `nats.ErrorHandler`, may take longer to hear of
  something than it takes until there is more. No more than 1000 of them wait for it. After that it
  hears how many errors it has missed, and the last of them, and of the connection what has become of
  it in the end.
- Nobody says what was deleted while the program was not connected. An MQTT broker does not even say
  when it has sent the last message of each topic, so nobody can tell that one is missing. A `State`
  goes on with it until there is another. If the program that has sent the message is still there, it
  gives it back to the broker on its next connection. And of a message that has expired a broker says
  nothing either.
- An MQTT broker need not know shared subscriptions and subscription identifiers, and the driver
  needs both. If the broker says that it does not, whatever needs them is said to fail. It may
  also send a message once for all the subscriptions of a program that it matches, where Mosquitto
  sends one for each. The client library keeps one of the identifiers then, so if the program
  reads the topic by name and by pattern, one of the two hears nothing. Nor may a procedure that the
  program serves, if it reads a pattern that finds the requests as well, such as `{all...}`.
- A network that stands still is noticed after about 4 to 8 seconds, and up to 5 later if it took
  long for something large to leave just before. How soon depends on the `KeepAlive` over MQTT, and
  on the `PingInterval` and the `FlusherTimeout` over NATS. The same goes for one that still brings
  something and takes nothing. So a broker that stops to read on purpose, as RabbitMQ does [when it
  runs out of memory](https://www.rabbitmq.com/docs/alarms), is given up as well. Once it is back,
  the program connects at its next attempt, which can be another 10 seconds over MQTT and 2 over
  NATS. All of these are for the program to set, as the client library has it.
- Over NATS that is so only if the program sends more than the system keeps for it. One that sends
  little hears of a network that takes nothing and still brings something once the server ends the
  connection, because that hears nothing of the program: after the same 6 to 8 minutes as above. What it
  has sent by then is lost. Over MQTT the broker does so after one and a half times the `KeepAlive`.
- A network can still be too slow to tell from one that stands still. What is written waits in the
  system first, and nobody is told for how long. The driver has it keep 128 KB, which Linux
  doubles. If the network takes more than about 4 seconds for that, which is less than 60 KB a
  second, a large message can end the connection. If it is retained, it ends each one after that as
  well, and never arrives. A faster network does that too if something on the way keeps more. A
  tunnel may, and so does Linux with a connection that the program makes itself: it comes to keep
  megabytes. So have such a connection keep little, with `SetWriteBuffer`, or have the driver wait
  for longer.
- Some MQTT brokers count only whole messages for the `KeepAlive`, where Mosquitto goes by whatever
  comes in. Then one that takes longer than one and a half times that, 7.5 seconds unless the program
  says otherwise, ends the connection, whether it leaves or comes. If it is retained, it ends each one
  after that as well, and never arrives, as one of 1.5 MB on a network of 100 KB a second. So have the
  `KeepAlive` be longer for large messages on a slow network.
- A NATS server ends the connection of a program that does not take what it has for it within its
  `write_deadline`, which is 10 seconds unless its configuration says otherwise. The rest is lost.
  Of four messages of 900 KB at once, one got through a network of 100 KB a second. With 60 seconds
  all of them did.
- These 128 KB, or twice as much on Linux, are also all that is on its way at a time. If the network
  took 100 milliseconds there and back, 2 to 3 MB a second got through on Linux. A program that
  needs more makes the connection itself, with `AttemptConnection` over MQTT and with
  `nats.SetCustomDialer` over NATS.
- What was sent just before a connection was lost can arrive after what is sent on the next one, if
  something on the way still has it, such as a proxy. When one ended connections that carried 100 MB
  a second, old messages came up to 70 milliseconds after newer ones. An MQTT broker ends the last
  connection of a program once the next one begins, if the program has a client id. So give it one.
  NATS knows nothing like that. If an old message must not pass for new, have a number in it, or
  a time.
- `Close` waits for up to 5 seconds until the broker has read what was sent, and for whoever is
  handling a request, decoding a message or being told something. What the broker has not read by
  then is dropped, and the error says so. Otherwise it could arrive much later, after what the
  program has sent since it was started again. What the `nats.ErrorHandler` has yet to hear of is
  dropped as well. If a connection was lost before that, `Close` says nothing of what was on its
  way: nobody knows what had arrived, and a program that only sends hears of that nowhere.
- Over NATS each message is a write of its own. nats.go would gather them and write them later,
  and then nobody knows what became of one, or could still give it up. So 190,000 messages of
  100 bytes went out in a second, and not 800,000.
- Mosquitto holds a small packet back until the one before it has been acknowledged. That can take
  40 milliseconds if the program has nothing to send just then, as right after a ping, which the
  driver sends every 2.5 seconds unless `KeepAlive` says otherwise. Of messages that came every 2
  milliseconds, those after a ping were up to 40 late, and so was one of a hundred answers with four
  calls at once. With `set_tcp_nodelay true` in the configuration of Mosquitto none was.
- MQTT takes a retained message of no bytes for the wish to have none kept, so one is refused. One
  that is larger than the broker takes is refused as well. If it is sent before the first
  connection nobody knows that yet, and the driver drops it when it does. So it does with one that
  the broker ends the connection for, if it says so. `Send` has returned nil by then, and it is
  `Close` that says so, unless there has been another message. If the broker ends the connection
  and does not say why, each one ends like that.
