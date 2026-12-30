// Package threepio lets a program exchange typed messages with others without
// knowing which transport carries them.
//
// A program names its topics and procedures once, and declares on a [Node] what
// it does with them:
//
//	var (
//		Temperature = threepio.Topic[Reading]{Name: "greenhouse/temperature"}
//		SetValve    = threepio.Procedure[ValveRequest, ValveResponse]{Name: "greenhouse/valve/set"}
//	)
//
//	n := threepio.New(d) // d is a driver: the only thing that knows the transport
//	temperature := threepio.NewState(n, Temperature, 2*time.Second)
//	valve := threepio.NewClient(n, SetValve, 3*time.Second)
//
//	if err := n.Open(ctx); err != nil {
//		return err
//	}
//	defer n.Close()
//
// There is one declaration for each thing a program needs of a topic or a
// procedure:
//
//   - [State] is what is true now: the newest message, unless it is too old.
//   - [Stream] is every message, for as long as somebody reads them.
//   - [Publisher] sends messages.
//   - [Client] calls a procedure, and [Handle] answers for one.
//
// # Transports
//
// A transport is connected by a driver, which implements package driver.
// Package memory has one that stays within the process, for tests. [Mux] makes
// one transport of several, for a program that is part on one and part on
// another. A driver written for one more transport is checked by package
// drivertest.
//
// # What holds on every transport
//
//   - What the transport cannot do is found by [Node.Open], not by the first message
//     that does not arrive.
//   - An error says what is known about a request, and so whether it can be sent again:
//     see [Client.Call]. None is ever sent again behind the program's back, nor kept for
//     when there is somebody to take it.
//   - No reader holds up the transport or another reader.
//   - What goes wrong where nobody waits for it is told to [Hooks], and so is that it
//     works again.
//   - Once [Node.Close] has returned, nothing of the node is running, and what was sent
//     and answered is out, or its error says that it may not have arrived.
//
// # Many at once
//
// Nothing here is global. A program that deals with many others of one kind, such
// as one screen that controls every greenhouse, opens a node for each, which
// comes and goes with it: one that hangs or fails holds up nobody else's. Where
// they share a transport, [Topic.Under] and [Procedure.Under] name the same
// endpoints for each.
package threepio
