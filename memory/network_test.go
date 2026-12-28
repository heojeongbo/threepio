package memory_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/memory"
)

var (
	Temperature = threepio.Topic[reading]{Name: "/greenhouse/temperature", Type: "reading"}
	SetValve    = threepio.Service[request, response]{Name: "/greenhouse/valve/set", Type: "valve"}
)

func double(_ context.Context, req *request) (*response, error) {
	return &response{Percent: req.Percent * 2}, nil
}

func TestNetwork_Declare(t *testing.T) {
	t.Run("two programs that mean different things by one name are found out", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		a, b := threepio.New(net.Driver()), threepio.New(net.Driver())
		defer a.Close()
		defer b.Close()

		threepio.NewPublisher(a, Temperature)
		retained := Temperature
		retained.Retained = true
		x.ErrorContains(threepio.NewPublisher(b, retained).Err(), "another program declares it as")
		x.ErrorContains(threepio.NewStream(b, retained).Err(), "another program declares it as")

		threepio.NewClient(a, SetValve, 1)
		other := SetValve
		other.Type = "another"
		x.ErrorContains(threepio.NewClient(b, other, 1).Err(), "another program declares it as")
		threepio.Handle(b, other, double)
		x.ErrorContains(b.Open(t.Context()), `serve "/greenhouse/valve/set": another program declares it as`)
	})
	t.Run("a topic and a service may share a name", func(t *testing.T) {
		x := require.New(t)
		a := threepio.New(memory.NewNetwork(driver.JSON).Driver())
		defer a.Close()

		x.NoError(threepio.NewPublisher(a, threepio.Topic[reading]{Name: "/valve"}).Err())
		x.NoError(threepio.NewClient(a, threepio.Service[request, response]{Name: "/valve", Type: "valve"}, 1).Err())
	})
	t.Run("one program serves a service at a time", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		a, b, c := threepio.New(net.Driver()), threepio.New(net.Driver()), threepio.New(net.Driver())
		defer c.Close()

		threepio.Handle(a, SetValve, double)
		threepio.Handle(b, SetValve, double)
		x.ErrorContains(b.Open(t.Context()), "another program already serves it")

		x.NoError(a.Close())
		threepio.Handle(c, SetValve, double)
		x.NoError(c.Open(t.Context()), "the first one has left")
	})
	t.Run("a program that leaves takes its own services along and nobody else's", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		stays, leaves, asks := threepio.New(net.Driver()), threepio.New(net.Driver()), threepio.New(net.Driver())
		defer stays.Close()
		defer asks.Close()
		setHeater := threepio.Service[request, response]{Name: "/greenhouse/heater/set", Type: "heater"}

		threepio.Handle(stays, SetValve, double)
		threepio.Handle(leaves, setHeater, double)
		valve := threepio.NewClient(asks, SetValve, time.Second)
		heater := threepio.NewClient(asks, setHeater, time.Second)
		for _, n := range []*threepio.Node{stays, leaves, asks} {
			x.NoError(n.Open(t.Context()))
		}
		x.NoError(leaves.Close())

		res, err := valve.Call(t.Context(), &request{Percent: 1})
		x.NoError(err)
		x.Equal(&response{Percent: 2}, res)
		_, err = heater.Call(t.Context(), &request{Percent: 1})
		x.ErrorIs(err, threepio.ErrNotSent)
		x.ErrorContains(err, "nobody serves it")
	})
}

func TestNetwork_Send(t *testing.T) {
	type unsendable struct{ C chan int }

	t.Run("a message that cannot be encoded was not sent", func(t *testing.T) {
		x := require.New(t)
		n := threepio.New(memory.NewNetwork(driver.JSON).Driver())
		defer n.Close()
		p := threepio.NewPublisher(n, threepio.Topic[unsendable]{Name: "/x"})
		c := threepio.NewClient(n, threepio.Service[unsendable, response]{Name: "/x"}, 1e9)
		x.NoError(n.Open(t.Context()))

		err := p.Send(t.Context(), &unsendable{})
		x.ErrorIs(err, threepio.ErrNotSent)
		x.ErrorContains(err, "encode the message")

		_, err = c.Call(t.Context(), &unsendable{})
		x.ErrorIs(err, threepio.ErrNotSent)
		x.ErrorContains(err, "encode the request")
	})
	t.Run("a response that cannot be encoded is a refusal", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		a, b := threepio.New(net.Driver()), threepio.New(net.Driver())
		defer a.Close()
		defer b.Close()
		s := threepio.Service[request, unsendable]{Name: "/x"}
		c := threepio.NewClient(a, s, 1e9)
		threepio.Handle(b, s, func(context.Context, *request) (*unsendable, error) { return &unsendable{}, nil })
		x.NoError(a.Open(t.Context()))
		x.NoError(b.Open(t.Context()))

		_, err := c.Call(t.Context(), &request{})
		x.ErrorIs(err, threepio.ErrRefused)
	})
}

func TestNetwork_Open(t *testing.T) {
	t.Run("a service declared by a program that is not open yet is served by nobody", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		a, b := threepio.New(net.Driver()), threepio.New(net.Driver())
		defer a.Close()
		defer b.Close()
		c := threepio.NewClient(a, SetValve, 1e9)
		threepio.Handle(b, SetValve, double)
		x.NoError(a.Open(t.Context()))

		_, err := c.Call(t.Context(), &request{Percent: 1})
		x.ErrorIs(err, threepio.ErrNotSent)
		x.ErrorContains(err, "nobody serves it")

		x.NoError(b.Open(t.Context()))
		res, err := c.Call(t.Context(), &request{Percent: 1})
		x.NoError(err)
		x.Equal(&response{Percent: 2}, res)
	})
	t.Run("it does not open with a context that has ended", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		n := threepio.New(memory.NewNetwork(driver.JSON).Driver())
		require.ErrorIs(t, n.Open(ctx), context.Canceled)
	})
}
