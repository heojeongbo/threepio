package threepio_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/examples/greenhouse"
	"github.com/heojeongbo/threepio/memory"
)

// house is the program at the other end in the examples: a greenhouse that
// knows how warm it is, and has a door and a valve.
type house struct {
	*threepio.Node
	temperature *threepio.Publisher[greenhouse.Reading]
	door        *threepio.Publisher[greenhouse.Door]
}

func newHouse(d driver.Driver) house {
	n := threepio.New(d)
	threepio.Handle(n, greenhouse.SetValve,
		func(_ context.Context, req *greenhouse.ValveRequest) (*greenhouse.ValveResponse, error) {
			return &greenhouse.ValveResponse{Percent: min(req.Percent, 80)}, nil // it is stiff
		})
	return house{
		Node:        n,
		temperature: threepio.NewPublisher(n, greenhouse.Temperature),
		door:        threepio.NewPublisher(n, greenhouse.DoorState),
	}
}

func Example() {
	ctx := context.Background()
	net := memory.NewNetwork(driver.JSON) // or whatever connects the two
	other := newHouse(net.Driver())
	defer other.Close()

	n := threepio.New(net.Driver())
	defer n.Close()
	temperature := threepio.NewState(n, greenhouse.Temperature, 2*time.Second)
	valve := threepio.NewClient(n, greenhouse.SetValve, 3*time.Second)
	if err := errors.Join(other.Open(ctx), n.Open(ctx)); err != nil {
		fmt.Println(err)
		return
	}

	_ = other.temperature.Send(ctx, &greenhouse.Reading{Celsius: 31})
	if now, ok := temperature.Get(); ok && now.Celsius > 30 {
		res, err := valve.Call(ctx, &greenhouse.ValveRequest{Percent: 100})
		if err != nil {
			fmt.Println(err)
			return
		}
		fmt.Printf("%v °C, so the valve is %d%% open\n", now.Celsius, res.Percent)
	}
	// Output: 31 °C, so the valve is 80% open
}

// A program that deals with many others of one kind opens a node for each. One
// that hangs or fails holds up nobody else's, and one that goes away takes only
// its own node with it.
func Example_many() {
	ctx := context.Background()
	screen := map[string]*threepio.State[greenhouse.Reading]{}
	for i, name := range []string{"north", "south"} {
		net := memory.NewNetwork(driver.JSON) // each has a transport of its own
		other := newHouse(net.Driver())
		defer other.Close()

		n := threepio.New(net.Driver())
		defer n.Close()
		screen[name] = threepio.NewState(n, greenhouse.Temperature, 2*time.Second)
		if err := errors.Join(other.Open(ctx), n.Open(ctx)); err != nil {
			fmt.Println(err)
			return
		}
		_ = other.temperature.Send(ctx, &greenhouse.Reading{Celsius: float64(20 + i)})
	}

	for _, name := range []string{"north", "south"} {
		now, _ := screen[name].Get()
		fmt.Printf("%s: %v °C\n", name, now.Celsius)
	}
	// Output:
	// north: 20 °C
	// south: 21 °C
}

// Where many of one kind share a transport, each has its endpoints under a name
// of its own, and a pattern reads them all.
func ExampleTopic_Under() {
	ctx := context.Background()
	net := memory.NewNetwork(driver.JSON)
	n := threepio.New(net.Driver())
	defer n.Close()

	north := threepio.NewPublisher(n, greenhouse.Temperature.Under("house/north"))
	all := threepio.NewStream(n, greenhouse.Temperature.Under("house/{name}"))
	if err := n.Open(ctx); err != nil {
		fmt.Println(err)
		return
	}
	sub, err := all.Subscribe(1)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer sub.Close()

	_ = north.Send(ctx, &greenhouse.Reading{Celsius: 20})
	m := <-sub.C
	fmt.Printf("%s: %v °C\n", m.Name, m.Value.Celsius)
	// Output: house/north/greenhouse/temperature: 20 °C
}

// What goes wrong without anybody having called is told to the hooks, and so is
// that it works again.
func ExampleHooks() {
	net := memory.NewNetwork(driver.JSON)
	n := threepio.New(net.Driver())
	defer n.Close()
	n.Hooks = threepio.Hooks{
		Failing:   func(_ threepio.Endpoint, err error) { fmt.Println(err) },
		Recovered: func(ep threepio.Endpoint) { fmt.Println(ep.Name, "works again") },
	}
	threepio.NewState(n, greenhouse.Temperature, 2*time.Second)
	if err := n.Open(context.Background()); err != nil {
		fmt.Println(err)
		return
	}

	mend := net.Interrupt() // as starting a broker again does
	mend()
	// Output:
	// threepio: subscribe "greenhouse/temperature": there is no connection
	// greenhouse/temperature works again
}

// Everybody who reads a topic shares its messages. Who wants to change one changes
// a copy.
func ExampleState_Get() {
	ctx := context.Background()
	net := memory.NewNetwork(driver.JSON)
	other := newHouse(net.Driver())
	defer other.Close()
	n := threepio.New(net.Driver())
	defer n.Close()
	temperature := threepio.NewState(n, greenhouse.Temperature, 2*time.Second)
	if err := errors.Join(other.Open(ctx), n.Open(ctx)); err != nil {
		fmt.Println(err)
		return
	}
	_ = other.temperature.Send(ctx, &greenhouse.Reading{Celsius: 21})

	now, ok := temperature.Get()
	if !ok {
		fmt.Println("nobody knows")
		return
	}
	corrected := *now // a slice, a map or a pointer in it would need a copy of its own
	corrected.Celsius -= 0.5
	fmt.Println(corrected.Celsius, now.Celsius)
	// Output: 20.5 21
}

// Close waits for a handler for as long as that takes. A program that cannot
// leaves without it.
func ExampleNode_Close() {
	ctx := context.Background()
	net := memory.NewNetwork(driver.JSON)
	n, other := threepio.New(net.Driver()), threepio.New(net.Driver())
	begun, jammed := make(chan struct{}), make(chan struct{})
	defer close(jammed)
	threepio.Handle(n, greenhouse.SetValve,
		func(context.Context, *greenhouse.ValveRequest) (*greenhouse.ValveResponse, error) {
			close(begun)
			<-jammed // and it takes no notice of its context
			return nil, errors.New("it is jammed")
		})
	valve := threepio.NewClient(other, greenhouse.SetValve, time.Minute)
	if err := errors.Join(n.Open(ctx), other.Open(ctx)); err != nil {
		fmt.Println(err)
		return
	}
	defer other.Close()
	go func() { _, _ = valve.Call(ctx, &greenhouse.ValveRequest{Percent: 50}) }()
	<-begun

	closed := make(chan error, 1)
	go func() { closed <- n.Close() }()
	select {
	case err := <-closed:
		fmt.Println("closed:", err)
	case <-time.After(10 * time.Millisecond):
		fmt.Println("a handler does not end")
	}
	// Output: a handler does not end
}

// What it takes to make sense of a message is asked for where it is read, and not while
// it is decoded. That happens where messages arrive, and on many transports nothing else
// does until it is done, such as the answer.
func ExampleStream() {
	ctx := context.Background()
	net := memory.NewNetwork(driver.JSON)
	other := newHouse(net.Driver())
	defer other.Close()
	offsetOf := threepio.Procedure[string, float64]{Name: "greenhouse/offset"} // of a sensor
	threepio.Handle(other.Node, offsetOf, func(context.Context, *string) (*float64, error) {
		celsius := -0.5
		return &celsius, nil
	})

	n := threepio.New(net.Driver())
	defer n.Close()
	readings := threepio.NewStream(n, greenhouse.Temperature)
	offset := threepio.NewClient(n, offsetOf, time.Second)
	if err := errors.Join(other.Open(ctx), n.Open(ctx)); err != nil {
		fmt.Println(err)
		return
	}
	sub, err := readings.Subscribe(10)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer sub.Close()
	_ = other.temperature.Send(ctx, &greenhouse.Reading{Celsius: 21})

	m := <-sub.C
	by, err := offset.Call(ctx, &m.Name)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(m.Value.Celsius + *by)
	// Output: 20.5
}

// Reading back what was just changed: the message that is there is the one from
// before.
func ExampleState_Wait() {
	ctx := context.Background()
	net := memory.NewNetwork(driver.JSON)
	other := newHouse(net.Driver())
	defer other.Close()
	n := threepio.New(net.Driver())
	defer n.Close()
	door := threepio.NewState(n, greenhouse.DoorState, threepio.NeverStale)
	if err := errors.Join(other.Open(ctx), n.Open(ctx)); err != nil {
		fmt.Println(err)
		return
	}
	_ = other.door.Send(ctx, &greenhouse.Door{Open: false})

	seen, _ := door.Last()
	go func() { _ = other.door.Send(ctx, &greenhouse.Door{Open: true}) }() // whatever opens it
	now, err := door.Wait(ctx, seen.At)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(now.Value.Open)
	// Output: true
}

// What an error says about the request decides what may be done next.
func ExampleClient_Call() {
	ctx := context.Background()
	n := threepio.New(memory.NewNetwork(driver.JSON).Driver())
	defer n.Close()
	valve := threepio.NewClient(n, greenhouse.SetValve, 3*time.Second)
	if err := n.Open(ctx); err != nil {
		fmt.Println(err)
		return
	}

	_, err := valve.Call(ctx, &greenhouse.ValveRequest{Percent: 50})
	switch {
	case errors.Is(err, threepio.ErrNotSent):
		fmt.Println("nobody heard it, so it is safe to ask again")
	case errors.Is(err, threepio.ErrNoAnswer):
		fmt.Println("the valve may have moved, so look before asking again")
	case errors.Is(err, threepio.ErrRefused):
		fmt.Println("it said no")
	}
	// Output: nobody heard it, so it is safe to ask again
}

// A program part of which has moved to another transport.
func ExampleMux() {
	ctx := context.Background()
	older, newer := memory.NewNetwork(driver.JSON), memory.NewNetwork(driver.JSON)
	other := newHouse(newer.Driver())
	defer other.Close()

	moved := func(ep threepio.Endpoint) bool { return driver.Match(greenhouse.SetValve.Name, ep.Name) }
	n := threepio.New(threepio.Mux(older.Driver(), threepio.Route{Match: moved, Driver: newer.Driver()}))
	defer n.Close()
	valve := threepio.NewClient(n, greenhouse.SetValve, 3*time.Second)
	if err := errors.Join(other.Open(ctx), n.Open(ctx)); err != nil {
		fmt.Println(err)
		return
	}

	res, err := valve.Call(ctx, &greenhouse.ValveRequest{Percent: 50})
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(res.Percent)
	// Output: 50
}
