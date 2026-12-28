package thermostat_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/examples/greenhouse"
	"github.com/heojeongbo/threepio/examples/thermostat"
	"github.com/heojeongbo/threepio/memory"
)

func TestThermostat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) { // time is a fake clock's
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)

		// The greenhouse is one more node on the same network.
		other := threepio.New(net.Driver())
		defer other.Close()
		temperature := threepio.NewPublisher(other, greenhouse.Temperature)
		valve := 0
		threepio.Handle(other, greenhouse.SetValve,
			func(_ context.Context, req *greenhouse.ValveRequest) (*greenhouse.ValveResponse, error) {
				valve = req.Percent
				return &greenhouse.ValveResponse{Percent: valve}, nil
			})
		x.NoError(other.Open(t.Context()))

		th := thermostat.New(net.Driver())
		defer th.Close()
		x.NoError(th.Open(t.Context()))

		x.ErrorIs(th.Step(t.Context()), thermostat.ErrNoReading)

		x.NoError(temperature.Send(t.Context(), &greenhouse.Reading{Celsius: 30}))
		x.NoError(th.Step(t.Context())) // the message is there: nothing to wait for
		x.Equal(0, valve)

		x.NoError(temperature.Send(t.Context(), &greenhouse.Reading{Celsius: 31}))
		x.NoError(th.Step(t.Context()))
		x.Equal(100, valve)

		time.Sleep(time.Minute) // the sensor went quiet
		x.ErrorIs(th.Step(t.Context()), thermostat.ErrNoReading)
	})
}
