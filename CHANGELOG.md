# Changelog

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
