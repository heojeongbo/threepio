// Package thermostat is a program that talks to a greenhouse, over whatever
// transport it is given.
package thermostat

import (
	"context"
	"errors"
	"time"

	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/examples/greenhouse"
)

// ErrNoReading says that nobody knows how warm it is.
var ErrNoReading = errors.New("there is no current reading")

// Thermostat opens the valve when it gets too warm.
type Thermostat struct {
	*threepio.Node
	temperature *threepio.State[greenhouse.Reading]
	valve       *threepio.Client[greenhouse.ValveRequest, greenhouse.ValveResponse]
}

// New returns a thermostat on the transport of d.
func New(d driver.Driver) *Thermostat {
	n := threepio.New(d)
	return &Thermostat{
		Node:        n,
		temperature: threepio.NewState(n, greenhouse.Temperature, 2*time.Second),
		valve:       threepio.NewClient(n, greenhouse.SetValve, 3*time.Second),
	}
}

// Step looks once, and opens the valve if it is too warm.
func (t *Thermostat) Step(ctx context.Context) error {
	now, ok := t.temperature.Get()
	if !ok {
		return ErrNoReading // a sensor that went quiet does not still read 20 °C
	}
	if now.Celsius <= 30 {
		return nil
	}
	_, err := t.valve.Call(ctx, &greenhouse.ValveRequest{Percent: 100})
	return err
}
