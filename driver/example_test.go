package driver_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/examples/greenhouse"
	"github.com/heojeongbo/threepio/memory"
)

// counted is a layer that counts what is sent, over whatever is behind it.
type counted struct {
	driver.Driver
	sent *atomic.Int64
}

func (l counted) Next() driver.Driver { return l.Driver }

func (l counted) DeclarePublisher(ep driver.Endpoint) (driver.Send, error) {
	send, err := driver.DeclarePublisher(l.Driver, ep)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, v any) error {
		l.sent.Add(1)
		return send(ctx, v)
	}, nil
}

// A layer changes one thing for every program on every transport, and neither
// side is told.
func ExampleLayer() {
	ctx := context.Background()
	var sent atomic.Int64
	n := threepio.New(counted{memory.NewNetwork(driver.JSON).Driver(), &sent})
	defer n.Close()
	temperature := threepio.NewPublisher(n, greenhouse.Temperature)
	if err := n.Open(ctx); err != nil {
		fmt.Println(err)
		return
	}

	err := errors.Join(
		temperature.Send(ctx, &greenhouse.Reading{Celsius: 20}),
		temperature.Send(ctx, &greenhouse.Reading{Celsius: 21}))
	fmt.Println(sent.Load(), err)
	// Output: 2 <nil>
}

// radio is a transport with something no other one has.
type radio struct{ line }

func (radio) SignalStrength() int { return 80 }

// What only one transport has, a program can ask for by describing it. It is
// found behind any layer, and a program that runs on other transports too does
// without it there.
func ExampleFind() {
	type signaller interface{ SignalStrength() int }

	for _, d := range []driver.Driver{readOnly{radio{}}, readOnly{line{}}} {
		if r, ok := driver.Find[signaller](d); ok {
			fmt.Printf("the signal is at %d%%\n", r.SignalStrength())
		} else {
			fmt.Println("there is no signal to speak of")
		}
	}
	// Output:
	// the signal is at 80%
	// there is no signal to speak of
}
