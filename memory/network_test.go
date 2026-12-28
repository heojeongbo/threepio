package memory_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/memory"
)

var (
	Temperature = threepio.Topic[reading]{Name: "greenhouse/temperature", Type: "reading"}
	DoorState   = threepio.Topic[door]{Name: "greenhouse/door", Type: "door", Retained: true}
	SetValve    = threepio.Procedure[request, response]{Name: "greenhouse/valve/set", Type: "valve"}
	SetHeater   = threepio.Procedure[request, response]{Name: "greenhouse/heater/set", Type: "heater"}
)

type door struct{ Open bool }

// slow is a codec during which something else happens.
type slow struct {
	driver.Codec
	meanwhile func()
}

func (c slow) Marshal(v any) ([]byte, error) {
	c.meanwhile()
	return c.Codec.Marshal(v)
}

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
		x.ErrorContains(b.Open(t.Context()), `serve "greenhouse/valve/set": another program declares it as`)
	})
	t.Run("a topic and a procedure may share a name", func(t *testing.T) {
		x := require.New(t)
		a := threepio.New(memory.NewNetwork(driver.JSON).Driver())
		defer a.Close()

		x.NoError(threepio.NewPublisher(a, threepio.Topic[reading]{Name: "valve"}).Err())
		x.NoError(threepio.NewClient(a, threepio.Procedure[request, response]{Name: "valve", Type: "valve"}, 1).Err())
	})
	t.Run("one program serves a procedure at a time", func(t *testing.T) {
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
	t.Run("a program that leaves takes its own procedures along and nobody else's", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		stays, leaves, asks := threepio.New(net.Driver()), threepio.New(net.Driver()), threepio.New(net.Driver())
		defer stays.Close()
		defer asks.Close()
		threepio.Handle(stays, SetValve, double)
		threepio.Handle(leaves, SetHeater, double)
		valve := threepio.NewClient(asks, SetValve, time.Second)
		heater := threepio.NewClient(asks, SetHeater, time.Second)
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
		p := threepio.NewPublisher(n, threepio.Topic[unsendable]{Name: "x"})
		c := threepio.NewClient(n, threepio.Procedure[unsendable, response]{Name: "x"}, 1e9)
		x.NoError(n.Open(t.Context()))

		err := p.Send(t.Context(), &unsendable{})
		x.ErrorIs(err, threepio.ErrNotSent)
		x.ErrorContains(err, "encode the message")

		_, err = c.Call(t.Context(), &unsendable{})
		x.ErrorIs(err, threepio.ErrNotSent)
		x.ErrorContains(err, "encode the request")
	})
	t.Run("what is given up while it is encoded reaches nobody", func(t *testing.T) {
		x := require.New(t)
		var giveUp context.CancelFunc
		net := memory.NewNetwork(slow{driver.JSON, func() { giveUp() }})
		a, b := threepio.New(net.Driver()), threepio.New(net.Driver())
		defer a.Close()
		defer b.Close()
		p := threepio.NewPublisher(a, DoorState)
		c := threepio.NewClient(a, SetValve, time.Second)
		s := threepio.NewState(b, DoorState, threepio.NeverStale)
		handled := 0
		threepio.Handle(b, SetValve, func(ctx context.Context, req *request) (*response, error) {
			handled++
			return double(ctx, req)
		})
		x.NoError(a.Open(t.Context()))
		x.NoError(b.Open(t.Context()))

		ctx, cancel := context.WithCancel(t.Context())
		giveUp = cancel
		err := p.Send(ctx, &door{Open: true})
		x.ErrorIs(err, threepio.ErrNotSent)
		x.ErrorIs(err, context.Canceled)
		_, ok := s.Get()
		x.False(ok)

		ctx, cancel = context.WithCancel(t.Context())
		giveUp = cancel
		_, err = c.Call(ctx, &request{Percent: 1})
		x.ErrorIs(err, threepio.ErrNotSent)
		x.ErrorIs(err, context.Canceled)
		x.NotErrorIs(err, threepio.ErrNoAnswer)
		x.NoError(b.Close()) // which waits for a handler
		x.Zero(handled)
	})
	t.Run("a response that cannot be encoded is a refusal", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		a, b := threepio.New(net.Driver()), threepio.New(net.Driver())
		defer a.Close()
		defer b.Close()
		s := threepio.Procedure[request, unsendable]{Name: "x"}
		c := threepio.NewClient(a, s, 1e9)
		threepio.Handle(b, s, func(context.Context, *request) (*unsendable, error) { return &unsendable{}, nil })
		x.NoError(a.Open(t.Context()))
		x.NoError(b.Open(t.Context()))

		_, err := c.Call(t.Context(), &request{})
		x.ErrorIs(err, threepio.ErrRefused)
	})
}

func TestNetwork_Open(t *testing.T) {
	t.Run("a procedure declared by a program that is not open yet is served by nobody", func(t *testing.T) {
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

func TestNetwork_Interrupt(t *testing.T) {
	// hear returns what n has said since the last time it was asked, of what goes wrong
	// and what works again.
	hear := func(n *threepio.Node) (said func() []string) {
		var all []string
		n.Hooks = threepio.Hooks{
			Failing:   func(_ threepio.Endpoint, err error) { all = append(all, err.Error()) },
			Recovered: func(ep threepio.Endpoint) { all = append(all, ep.Name+" works again") },
		}
		return func() []string {
			defer func() { all = nil }()
			return all
		}
	}
	const (
		temperatureLost  = `threepio: subscribe "greenhouse/temperature": there is no connection`
		temperatureAgain = "greenhouse/temperature works again"
		valveLost        = `threepio: serve "greenhouse/valve/set": there is no connection`
		valveAgain       = "greenhouse/valve/set works again"
	)

	t.Run("nothing gets through until it is mended", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			net := memory.NewNetwork(driver.JSON)
			a, b := threepio.New(net.Driver()), threepio.New(net.Driver())
			defer a.Close()
			defer b.Close()
			said := hear(b)
			p := threepio.NewPublisher(a, Temperature)
			c := threepio.NewClient(a, SetValve, time.Hour)
			s := threepio.NewState(b, Temperature, time.Minute)
			threepio.Handle(b, SetValve, double)
			x.NoError(a.Open(t.Context()))
			x.NoError(b.Open(t.Context()))
			x.Empty(said())

			mend := net.Interrupt()
			x.ElementsMatch([]string{temperatureLost, valveLost}, said())
			err := p.Send(t.Context(), &reading{Celsius: 20})
			x.ErrorIs(err, threepio.ErrNotSent)
			x.ErrorContains(err, "there is no connection")
			_, err = c.Call(t.Context(), &request{Percent: 1})
			x.ErrorIs(err, threepio.ErrNotSent)
			x.ErrorContains(err, "there is no connection")

			mend()
			x.ElementsMatch([]string{temperatureAgain, valveAgain}, said())
			_, ok := s.Get()
			x.False(ok, "what was not sent does not come later")
			x.NoError(p.Send(t.Context(), &reading{Celsius: 21}))
			v, _ := s.Get()
			x.Equal(&reading{Celsius: 21}, v)
			_, err = c.Call(t.Context(), &request{Percent: 1})
			x.NoError(err)
		})
	})
	t.Run("a retained topic takes its last message and delivers it later", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		a, b := threepio.New(net.Driver()), threepio.New(net.Driver())
		defer a.Close()
		defer b.Close()
		p := threepio.NewPublisher(a, DoorState)
		s := threepio.NewState(b, DoorState, threepio.NeverStale)
		x.NoError(a.Open(t.Context()))
		x.NoError(b.Open(t.Context()))
		x.NoError(p.Send(t.Context(), &door{Open: false}))

		mend := net.Interrupt()
		x.NoError(p.Send(t.Context(), &door{Open: true}))
		v, _ := s.Get()
		x.Equal(&door{Open: false}, v)
		mend()
		v, _ = s.Get()
		x.Equal(&door{Open: true}, v)
	})
	t.Run("an answer gets out only if there is a connection when it is given", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			net := memory.NewNetwork(driver.JSON)
			a, b := threepio.New(net.Driver()), threepio.New(net.Driver())
			defer a.Close()
			defer b.Close()
			c := threepio.NewClient(a, SetValve, time.Hour)
			handled := 0
			threepio.Handle(b, SetValve, func(ctx context.Context, req *request) (*response, error) {
				time.Sleep(time.Minute)
				handled++
				return double(ctx, req)
			})
			x.NoError(a.Open(t.Context()))
			x.NoError(b.Open(t.Context()))

			// interrupted is for how long there is no connection while one is handled.
			ask := func(interrupted time.Duration) error {
				time.AfterFunc(time.Second, func() {
					mend := net.Interrupt()
					time.AfterFunc(interrupted, mend)
				})
				_, err := c.Call(t.Context(), &request{Percent: 1})
				return err
			}
			x.NoError(ask(time.Second))
			began := time.Now()
			x.ErrorIs(ask(2*time.Minute), threepio.ErrNoAnswer)
			x.Equal(time.Hour, time.Since(began), "nobody tells the caller")
			synctest.Wait()
			x.Equal(2, handled)
		})
	})
	t.Run("programs come and go meanwhile", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		mend := net.Interrupt()
		stays, leaves, later := threepio.New(net.Driver()), threepio.New(net.Driver()), threepio.New(net.Driver())
		defer stays.Close()
		defer later.Close()
		staysSaid, leavesSaid, laterSaid := hear(stays), hear(leaves), hear(later)
		threepio.NewState(stays, Temperature, time.Minute)
		threepio.NewState(leaves, Temperature, time.Minute)
		threepio.Handle(stays, SetValve, double)
		threepio.Handle(later, SetHeater, double)
		x.NoError(stays.Open(t.Context()))
		x.NoError(leaves.Open(t.Context()))
		x.ElementsMatch([]string{temperatureLost, valveLost}, staysSaid())
		x.Equal([]string{temperatureLost}, leavesSaid())

		x.NoError(leaves.Close())
		mend()
		x.ElementsMatch([]string{temperatureAgain, valveAgain}, staysSaid())
		x.Empty(leavesSaid())
		x.Empty(laterSaid(), "it is not open")

		net.Interrupt()()
		x.Empty(laterSaid(), "it still is not")
	})
	t.Run("it takes the last of several to mend it", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		n := threepio.New(net.Driver())
		defer n.Close()
		said := hear(n)
		p := threepio.NewPublisher(n, Temperature)
		threepio.NewState(n, Temperature, time.Minute)
		x.NoError(n.Open(t.Context()))

		first, second := net.Interrupt(), net.Interrupt()
		first()
		first()
		x.Equal([]string{temperatureLost}, said())
		x.ErrorIs(p.Send(t.Context(), &reading{}), threepio.ErrNotSent)
		second()
		x.Equal([]string{temperatureAgain}, said())
		x.NoError(p.Send(t.Context(), &reading{}))
	})
}
